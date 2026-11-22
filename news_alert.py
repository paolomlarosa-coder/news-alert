#!/usr/bin/env python3
"""
News Alert - monitor di notizie in tempo reale (solo libreria standard Python 3.8+).

Legge feed RSS/Atom, filtra per temi (maranza, violenza, stranieri, manifestazioni,
virale...), raggruppa le notizie sulla stessa storia, calcola un punteggio
(parole chiave + numero di testate che la riprendono + freschezza) e ti avvisa
su Telegram e/o ntfy (push sul telefono) e/o console.

Uso:
    python news_alert.py            # ciclo continuo
    python news_alert.py --once     # un solo giro (utile per cron / Utilita' di pianificazione)
    python news_alert.py --dry      # non invia nulla, stampa solo
    python news_alert.py --config altro.json
"""
import argparse
import html
import json
import os
import re
import sqlite3
import sys
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime

HERE = os.path.dirname(os.path.abspath(__file__))
UA = "Mozilla/5.0 (compatible; NewsAlert/1.0)"
STOP = set("""
della delle dello degli dopo sono nella nello nelle negli come anche cosa dove quando
tutti tutto sulla sulle sullo sugli questo questa questi queste ancora dalla dalle
dallo dagli viene stato stata stati state sulla essere hanno aveva prima contro
""".split())


# --------------------------------------------------------------------------- utils
def log(*a):
    print(datetime.now().strftime("%H:%M:%S"), *a, flush=True)


def load_config(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def strip_tags(s):
    return html.unescape(re.sub(r"<[^>]+>", " ", s or "")).strip()


def tokens(title):
    words = re.findall(r"[a-zàèéìòù0-9]{4,}", title.lower())
    return {w[:6] for w in words if w not in STOP}  # radice a 6 lettere: accoltellati ~ accoltellano


def same_story(a, b):
    if not a or not b:
        return False
    inter = len(a & b)
    if inter < 3:
        return False
    return inter / len(a | b) >= 0.35 or inter / min(len(a), len(b)) >= 0.5


def parse_date(s):
    if not s:
        return None
    s = s.strip()
    try:
        d = parsedate_to_datetime(s)
    except Exception:
        try:
            d = datetime.fromisoformat(s.replace("Z", "+00:00"))
        except Exception:
            return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return d


def local(tag):
    return tag.rsplit("}", 1)[-1]


# --------------------------------------------------------------------------- fetch
def fetch_feed(feed, timeout=20):
    """Ritorna lista di dict(title, link, summary, date, source)."""
    req = urllib.request.Request(feed["url"], headers={"User-Agent": UA})
    data = None
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                data = r.read()
            break
        except urllib.error.HTTPError as e:
            if e.code in (429, 503) and attempt < 2:
                time.sleep(8 * (attempt + 1))  # troppe richieste: aspetta e riprova
                continue
            raise
    root = ET.fromstring(data)
    out = []
    for el in root.iter():
        t = local(el.tag)
        if t not in ("item", "entry"):
            continue
        d = {"title": "", "link": "", "summary": "", "date": None, "source": feed["name"]}
        for c in el:
            ct = local(c.tag)
            if ct == "title":
                d["title"] = strip_tags(c.text)
            elif ct == "link":
                d["link"] = (c.text or "").strip() or c.attrib.get("href", "")
            elif ct in ("description", "summary", "content"):
                d["summary"] = strip_tags(c.text)[:400]
            elif ct in ("pubDate", "published", "updated", "date"):
                d["date"] = d["date"] or parse_date(c.text)
            elif ct == "source" and feed.get("google"):
                d["source"] = strip_tags(c.text) or d["source"]
        if feed.get("google"):
            # i titoli di Google News finiscono con " - Testata"
            m = re.match(r"^(.*)\s-\s([^-]{2,40})$", d["title"])
            if m:
                d["title"] = m.group(1).strip()
                if d["source"] == feed["name"]:
                    d["source"] = m.group(2).strip()
            d["summary"] = ""  # in Google News e' solo un link ripetuto
        if d["title"] and d["link"]:
            out.append(d)
    return out


# --------------------------------------------------------------------------- scoring
class Scorer:
    def __init__(self, cfg):
        self.cats = {
            name: (re.compile(c["regex"], re.I), float(c["weight"]))
            for name, c in cfg["categories"].items()
        }
        self.combos = [(set(c["cats"]), float(c["bonus"])) for c in cfg.get("combos", [])]
        self.exclude = re.compile(cfg["exclude_regex"], re.I) if cfg.get("exclude_regex") else None
        self.src_w = float(cfg.get("per_extra_source", 1.0))

    def classify(self, text):
        if self.exclude and self.exclude.search(text):
            return set(), 0.0
        found = {n for n, (rx, _) in self.cats.items() if rx.search(text)}
        score = sum(self.cats[n][1] for n in found)
        for need, bonus in self.combos:
            if need <= found:
                score += bonus
        return found, score

    def total(self, base, n_sources, age_min):
        s = base + self.src_w * max(0, n_sources - 1)
        if age_min is not None:
            if age_min <= 30:
                s += 1.0
            elif age_min <= 120:
                s += 0.5
        return round(s, 1)


# --------------------------------------------------------------------------- db
def open_db(path):
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE IF NOT EXISTS seen (link TEXT PRIMARY KEY, ts REAL)")
    db.execute(
        """CREATE TABLE IF NOT EXISTS stories (
            id INTEGER PRIMARY KEY AUTOINCREMENT, tokens TEXT, title TEXT, link TEXT,
            sources TEXT, cats TEXT, base REAL, first_seen REAL, level INTEGER DEFAULT 0)"""
    )
    try:  # level = pubblicata in elenco (0/1/2), loud = avvisata con suono (0/1/2)
        db.execute("ALTER TABLE stories ADD COLUMN loud INTEGER DEFAULT 0")
    except sqlite3.OperationalError:
        pass
    return db


def cleanup(db, hours=72):
    cut = time.time() - hours * 3600
    db.execute("DELETE FROM seen WHERE ts < ?", (cut,))
    db.execute("DELETE FROM stories WHERE first_seen < ?", (cut,))
    db.commit()


# --------------------------------------------------------------------------- notify
def http_post(url, payload, headers=None, timeout=20):
    body = json.dumps(payload).encode("utf-8")
    h = {"Content-Type": "application/json", "User-Agent": UA}
    h.update(headers or {})
    req = urllib.request.Request(url, data=body, headers=h, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def notify(cfg, title, body, link, priority, dry=False):
    n = cfg.get("notify", {})
    print("\n" + "=" * 60 + f"\n{title}\n{body}\n{link}\n" + "=" * 60, flush=True)
    if dry:
        return
    tg = n.get("telegram", {})
    token = os.environ.get("TELEGRAM_TOKEN") or tg.get("token")
    chat = os.environ.get("TELEGRAM_CHAT_ID") or tg.get("chat_id")
    if token and chat and "INSERISCI" not in str(token) and priority >= 3:
        try:
            text = f"<b>{html.escape(title)}</b>\n{html.escape(body)}\n{html.escape(link)}"
            http_post(
                f"https://api.telegram.org/bot{token}/sendMessage",
                {"chat_id": chat, "text": text, "parse_mode": "HTML",
                 "disable_web_page_preview": False},
            )
        except Exception as e:
            log("Telegram errore:", e)
    nt = n.get("ntfy", {})
    topic = os.environ.get("NTFY_TOPIC") or nt.get("topic")
    if topic and "INSERISCI" not in str(topic):
        try:
            http_post(
                nt.get("server", "https://ntfy.sh") + "/",
                {"topic": topic, "title": title, "message": body, "click": link,
                 "priority": int(priority),
                 "tags": ["rotating_light"] if priority >= 4 else ["newspaper"]},
            )
        except Exception as e:
            log("ntfy errore:", e)


# --------------------------------------------------------------------------- core
def in_window(cfg):
    """True se adesso (ora locale) cade in una delle fasce 'send_windows' (es. '08:00-09:00')."""
    wins = cfg.get("send_windows")
    if not wins:
        return True
    try:
        from zoneinfo import ZoneInfo
        now = datetime.now(ZoneInfo(cfg.get("timezone", "Europe/Rome")))
    except Exception:
        now = datetime.now(timezone(timedelta(hours=1)))
    cur = now.hour * 60 + now.minute
    for w in wins:
        a, b = w.split("-")
        ah, am = a.split(":")
        bh, bm = b.split(":")
        if int(ah) * 60 + int(am) <= cur < int(bh) * 60 + int(bm):
            return True
    return False


def save_archive(rows, dry=False):
    # archivio storico: archive.json (committato dal workflow), max 6000 notizie
    if dry or not rows:
        return
    path = os.path.join(HERE, "archive.json")
    try:
        data = json.load(open(path, encoding="utf-8"))
    except Exception:
        data = []
    idx = {d["l"]: d for d in data}
    for r in rows:
        old = idx.get(r["l"])
        if old:
            r["ts"] = old["ts"]
            r["s"] = max(r["s"], old["s"])
            r["c"] = sorted(set(r["c"]) | set(old["c"]))
        idx[r["l"]] = r
    data = sorted(idx.values(), key=lambda d: -d["ts"])[:6000]
    json.dump(data, open(path, "w", encoding="utf-8"), ensure_ascii=False, separators=(",", ":"))


def backfill(cfg, scorer, days=30, step=3):
    # recupera l'ultimo periodo dai feed Google News (operatori after:/before:) e lo mette nell'archivio
    today = datetime.now(timezone.utc).date()
    stories = []   # {tk, title, link, srcs, cats, base, ts}
    for feed in cfg["feeds"]:
        if "when:1d" not in feed["url"]:
            continue
        for off in range(0, days, step):
            a = today - timedelta(days=off + step)
            b = today - timedelta(days=off - 1)
            f = dict(feed, url=feed["url"].replace("when:1d", f"after:{a}+before:{b}"))
            time.sleep(float(cfg.get("feed_delay_sec", 2)))
            try:
                items = fetch_feed(f)
            except Exception as e:
                log(f"[!] {feed['name']} {a}: {e}")
                continue
            for it in items:
                cats, base = scorer.classify(f"{it['title']} {it['summary']}")
                if not cats:
                    continue
                tk = tokens(it["title"])
                ts = int(it["date"].timestamp()) if it["date"] else int(time.time())
                for st in stories:
                    if same_story(tk, st["tk"]):
                        st["srcs"].add(it["source"]); st["cats"] |= set(cats); st["base"] = max(st["base"], base)
                        st["ts"] = min(st["ts"], ts)
                        break
                else:
                    stories.append({"tk": tk, "title": it["title"], "link": it["link"], "srcs": {it["source"]},
                                    "cats": set(cats), "base": base, "ts": ts})
        log(f"backfill: {feed['name']} ok, {len(stories)} storie")
    floor = float(cfg.get("floor_threshold", 2.5))
    rows = []
    for st in stories:
        sc = scorer.total(st["base"], len(st["srcs"]), None)
        if sc >= floor:
            rows.append({"t": st["title"], "l": st["link"], "s": round(sc, 1), "c": sorted(st["cats"]),
                         "n": len(st["srcs"]), "ts": st["ts"]})
    save_archive(rows)
    log(f"backfill completato: {len(rows)} notizie in archivio")


def run_cycle(cfg, db, scorer, dry=False, force=False):
    # Fuori dalle fasce orarie le notizie vengono comunque pubblicate nell'elenco di ntfy,
    # ma in silenzio (priorita' 1). Nelle fasce arrivano con suono (priorita' 3-5).
    loud_ok = force or in_window(cfg)
    now = datetime.now(timezone.utc)
    max_age = timedelta(hours=float(cfg.get("max_age_hours", 6)))
    threshold = float(cfg.get("alert_threshold", 4.0))
    floor = float(cfg.get("floor_threshold", 2.5))
    silent_cap = int(cfg.get("max_silent_per_cycle", 15))
    boom_sources = int(cfg.get("boom_sources", 4))
    cap = int(cfg.get("max_alerts_per_cycle", 5))
    touched = {}

    for feed in cfg["feeds"]:
        time.sleep(float(cfg.get("feed_delay_sec", 2)))  # pausa tra un feed e l'altro
        try:
            items = fetch_feed(feed)
        except Exception as e:
            log(f"[!] feed '{feed['name']}' non raggiungibile: {e}")
            continue
        for it in items:
            if db.execute("SELECT 1 FROM seen WHERE link=?", (it["link"],)).fetchone():
                continue
            db.execute("INSERT OR IGNORE INTO seen VALUES (?,?)", (it["link"], time.time()))
            if it["date"] and now - it["date"] > max_age:
                continue
            text = f"{it['title']} {it['summary']}"
            cats, base = scorer.classify(text)
            if not cats:
                continue
            tk = tokens(it["title"])
            row = None
            for r in db.execute("SELECT id,tokens,sources,base,cats FROM stories"):
                if same_story(tk, set(json.loads(r[1]))):
                    row = r
                    break
            if row:
                sources = set(json.loads(row[2]))
                sources.add(it["source"])
                base = max(base, row[3])
                cats = cats | set(json.loads(row[4]))
                db.execute(
                    "UPDATE stories SET sources=?, base=?, cats=? WHERE id=?",
                    (json.dumps(sorted(sources)), base, json.dumps(sorted(cats)), row[0]),
                )
                sid = row[0]
            else:
                cur = db.execute(
                    "INSERT INTO stories (tokens,title,link,sources,cats,base,first_seen) "
                    "VALUES (?,?,?,?,?,?,?)",
                    (json.dumps(sorted(tk)), it["title"], it["link"],
                     json.dumps([it["source"]]), json.dumps(sorted(cats)), base, time.time()),
                )
                sid = cur.lastrowid
            age = (now - it["date"]).total_seconds() / 60 if it["date"] else None
            touched[sid] = age if sid not in touched or age is None else min(age, touched[sid])
    db.commit()

    # valuta tutte le storie recenti (non solo quelle toccate in questo giro):
    # cosi' nulla di importante si perde fuori dalle fasce orarie o per il limite di avvisi
    pending_cut = time.time() - float(cfg.get("pending_hours", 14)) * 3600
    cand = [r[0] for r in db.execute("SELECT id FROM stories WHERE first_seen >= ?", (pending_cut,))]
    loud_q, silent_q = [], []
    arch_rows = []
    for sid in cand:
        age = touched.get(sid)
        title, link, srcs, cats, base, level, loud, first_seen = db.execute(
            "SELECT title,link,sources,cats,base,level,loud,first_seen FROM stories WHERE id=?", (sid,)
        ).fetchone()
        srcs = json.loads(srcs)
        score = scorer.total(base, len(srcs), age)
        if score >= floor:
            arch_rows.append({"t": title, "l": link, "s": round(score, 1), "c": json.loads(cats),
                              "n": len(srcs), "ts": int(first_seen)})
        boom = score >= threshold and len(srcs) >= boom_sources
        new_level = 2 if boom else 1
        row = (score, sid, title, link, srcs, json.loads(cats), new_level)
        if loud_ok and score >= threshold and loud < new_level:
            loud_q.append(row)      # avviso con suono (nelle fasce orarie)
        elif score >= floor and level < new_level and not (score >= threshold and loud_ok):
            silent_q.append(row)    # solo in elenco, senza suono
    loud_q.sort(reverse=True)
    silent_q.sort(reverse=True)

    for score, sid, title, link, srcs, cats, lvl in loud_q[:cap]:
        if lvl == 2 or score >= 8:
            prio = 5
        elif score >= 6:
            prio = 4
        else:
            prio = 3
        head = ("🔥 STA ESPLODENDO" if lvl == 2 else "🚨 Nuova notizia") + f" (punteggio {score})"
        body = f"{title}\nTemi: {', '.join(cats)}\nTestate ({len(srcs)}): {', '.join(srcs[:6])}"
        notify(cfg, head, body, link, prio, dry)
        db.execute("UPDATE stories SET level=MAX(level,?), loud=? WHERE id=?", (lvl, lvl, sid))
    for score, sid, title, link, srcs, cats, lvl in silent_q[:silent_cap]:
        head = f"📰 {score} · {', '.join(cats)}"
        body = f"{title}\nTestate ({len(srcs)}): {', '.join(srcs[:6])}"
        notify(cfg, head, body, link, 1, dry)
        db.execute("UPDATE stories SET level=? WHERE id=?", (lvl, sid))
    save_archive(arch_rows, dry)
    db.commit()  # quel che supera i limiti resta in attesa per il prossimo giro
    log(f"giro completato: {len(touched)} storie rilevanti, "
        f"{min(len(loud_q), cap)} avvisi con suono, {min(len(silent_q), silent_cap)} in silenzio")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default=os.path.join(HERE, "config.json"))
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--dry", action="store_true")
    ap.add_argument("--backfill", type=int, default=0, help="recupera gli ultimi N giorni nell'archivio")
    ap.add_argument("--force", action="store_true", help="ignora le fasce orarie")
    a = ap.parse_args()
    cfg = load_config(a.config)
    db = open_db(os.path.join(HERE, cfg.get("db_file", "news_alert.db")))
    scorer = Scorer(cfg)
    if a.backfill:
        backfill(cfg, scorer, a.backfill)
        return
    every = int(cfg.get("poll_minutes", 5)) * 60
    log(f"avviato: {len(cfg['feeds'])} feed, controllo ogni {every // 60} min")
    while True:
        try:
            cleanup(db)
            run_cycle(cfg, db, scorer, a.dry, a.force)
        except Exception as e:
            log("errore nel giro:", e)
        if a.once:
            break
        time.sleep(every)


if __name__ == "__main__":
    sys.exit(main())
