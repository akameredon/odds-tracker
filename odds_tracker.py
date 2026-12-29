#!/usr/bin/env python3
"""EPL odds collector, pattern detector and grader. Standard library only.

  python odds_tracker.py loop      run continuously (checks every 5 minutes)
  python odds_tracker.py once      one cycle, for cron / Task Scheduler
  python odds_tracker.py report    how each pattern has performed

Needs ODDS_API_KEY. Optional: TELEGRAM_TOKEN and TELEGRAM_CHAT_ID.
"""
import json, os, sqlite3, sys, time, urllib.parse, urllib.request
from datetime import datetime, timezone

API = "https://api.the-odds-api.com/v4"
SPORT = "soccer_epl"
SHARP = "pinnacle"
# Up to 10 bookmakers cost the same as 1 region: 1 credit per call for h2h.
BOOKS = ["pinnacle", "onexbet", "williamhill", "marathonbet", "betsson",
         "unibet_se", "betvictor", "sport888", "coolbet", "tipico_de"]
DB = os.getenv("ODDS_DB", "odds.db")

STEAM_DROP, STEAM_BOOKS = 0.05, 3        # 5% shorter at 3+ books
STEAM_WINDOW = 20 * 60                   # seconds (15 min polls plus jitter)
LAG_SHARP_DROP, LAG_EDGE = 0.03, 0.02    # Pinnacle moved 3%, book still +2% EV
FAKE_DRIFT, FAKE_CRASH = 0.05, 0.03      # drifted 5%, then 3% below opening
CREDIT_FLOOR = 10

SCHEMA = """
CREATE TABLE IF NOT EXISTS events(id TEXT PRIMARY KEY, kickoff INTEGER, home TEXT,
  away TEXT, result TEXT);
CREATE TABLE IF NOT EXISTS snapshots(event_id TEXT, ts INTEGER, book TEXT,
  outcome TEXT, price REAL, PRIMARY KEY(event_id, ts, book, outcome));
CREATE TABLE IF NOT EXISTS signals(event_id TEXT, pattern TEXT, outcome TEXT,
  ts INTEGER, book TEXT, price REAL, PRIMARY KEY(event_id, pattern, outcome));
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value REAL);
"""

def connect():
    db = sqlite3.connect(DB)
    db.executescript(SCHEMA)
    return db

def get_meta(db, key, default=0.0):
    row = db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    return row[0] if row else default

def set_meta(db, key, value):
    db.execute("INSERT OR REPLACE INTO meta VALUES(?,?)", (key, value))

def fetch(db, path, **params):
    params["apiKey"] = os.environ["ODDS_API_KEY"]
    url = f"{API}{path}?{urllib.parse.urlencode(params)}"
    with urllib.request.urlopen(url, timeout=30) as r:
        remaining = r.headers.get("x-requests-remaining")
        if remaining is not None:
            set_meta(db, "remaining", float(remaining))
        return json.load(r)

def iso_to_ts(s):
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp())

def poll_interval(seconds_to_kickoff):
    """Spend credits where the movement is: close to kickoff."""
    hours = seconds_to_kickoff / 3600
    if hours <= 2:  return 15 * 60
    if hours <= 6:  return 60 * 60
    if hours <= 48: return 6 * 3600
    return 24 * 3600

def save_events(db, events):
    for e in events:
        db.execute("""INSERT INTO events(id,kickoff,home,away) VALUES(?,?,?,?)
          ON CONFLICT(id) DO UPDATE SET kickoff=excluded.kickoff""",
          (e["id"], iso_to_ts(e["commence_time"]), e["home_team"], e["away_team"]))

def save_odds(db, data, now):
    for e in data:
        if iso_to_ts(e["commence_time"]) <= now:
            continue                      # ignore in-play prices
        save_events(db, [e])
        for b in e["bookmakers"]:
            for m in b["markets"]:
                if m["key"] != "h2h":
                    continue
                for o in m["outcomes"]:
                    db.execute("INSERT OR IGNORE INTO snapshots VALUES(?,?,?,?,?)",
                               (e["id"], now, b["key"], o["name"], o["price"]))

def prices_at(db, event_id, ts):
    out = {}
    for book, outcome, price in db.execute(
            "SELECT book,outcome,price FROM snapshots WHERE event_id=? AND ts=?",
            (event_id, ts)):
        out.setdefault(book, {})[outcome] = price
    return out

def fair_probs(prices):
    """Strip the bookmaker margin (proportional method)."""
    if not prices or len(prices) != 3:
        return None
    total = sum(1 / p for p in prices.values())
    return {k: (1 / p) / total for k, p in prices.items()}

def detect(db, event_id, now):
    kickoff, home, away = db.execute(
        "SELECT kickoff,home,away FROM events WHERE id=?", (event_id,)).fetchone()
    times = [r[0] for r in db.execute(
        "SELECT DISTINCT ts FROM snapshots WHERE event_id=? ORDER BY ts", (event_id,))]
    if len(times) < 2 or times[-1] != now:
        return []
    latest, previous = prices_at(db, event_id, now), prices_at(db, event_id, times[-2])
    found = []

    def best(outcome):
        return max(((p[outcome], b) for b, p in latest.items() if outcome in p),
                   default=(None, None))

    def add(pattern, outcome, price, book):
        if price is None:
            return
        cur = db.execute("INSERT OR IGNORE INTO signals VALUES(?,?,?,?,?,?)",
                         (event_id, pattern, outcome, now, book, price))
        if cur.rowcount:
            found.append(f"{pattern}: {home} v {away} -> {outcome} @ {price} ({book})")

    window = [t for t in times[:-1] if now - t <= STEAM_WINDOW]
    base = prices_at(db, event_id, window[0]) if window else {}
    fair = fair_probs(latest.get(SHARP))

    for outcome in (home, "Draw", away):
        if kickoff - now <= 2 * 3600:
            moved = [b for b in latest if outcome in latest[b] and outcome in base.get(b, {})
                     and latest[b][outcome] <= base[b][outcome] * (1 - STEAM_DROP)]
            if len(moved) >= STEAM_BOOKS:
                price, book = best(outcome)  # what you could still get now
                add("late_steam", outcome, price, book)

        new = latest.get(SHARP, {}).get(outcome)
        old = previous.get(SHARP, {}).get(outcome)
        if fair and new and old and new <= old * (1 - LAG_SHARP_DROP):
            price, book = max(((p[outcome], b) for b, p in latest.items()
                               if b != SHARP and outcome in p), default=(None, None))
            if price and price * fair[outcome] - 1 >= LAG_EDGE:
                add("soft_book_lag", outcome, price, book)

        line = [r[0] for r in db.execute("""SELECT price FROM snapshots WHERE
            event_id=? AND book=? AND outcome=? ORDER BY ts""", (event_id, SHARP, outcome))]
        if (kickoff - now <= 6 * 3600 and len(line) >= 3 and new
                and max(line) >= line[0] * (1 + FAKE_DRIFT)
                and new <= line[0] * (1 - FAKE_CRASH)):
            price, book = best(outcome)
            add("head_fake", outcome, price, book)
    return found

def alert(text):
    print(text)
    token, chat = os.getenv("TELEGRAM_TOKEN"), os.getenv("TELEGRAM_CHAT_ID")
    if token and chat:
        body = urllib.parse.urlencode({"chat_id": chat, "text": text}).encode()
        try:
            urllib.request.urlopen(
                f"https://api.telegram.org/bot{token}/sendMessage", body, timeout=15)
        except OSError as err:
            print("telegram failed:", err)

def grade(db, scores):
    for e in scores:
        if not e.get("completed") or not e.get("scores"):
            continue
        s = {x["name"]: int(x["score"]) for x in e["scores"]}
        h, a = s[e["home_team"]], s[e["away_team"]]
        result = e["home_team"] if h > a else e["away_team"] if a > h else "Draw"
        db.execute("UPDATE events SET result=? WHERE id=?", (result, e["id"]))

def cycle(db, now=None):
    now = now or int(time.time())
    remaining = get_meta(db, "remaining", 500)
    if now - get_meta(db, "events_at") >= 6 * 3600:      # free endpoint
        save_events(db, fetch(db, f"/sports/{SPORT}/events"))
        set_meta(db, "events_at", now)
    # reset the guard when a new month starts
    month = datetime.fromtimestamp(now, timezone.utc).month
    if month != get_meta(db, "month", month):
        remaining = 500
    set_meta(db, "month", month)

    nxt = db.execute("SELECT MIN(kickoff) FROM events WHERE kickoff>?", (now,)).fetchone()[0]
    # 60s of slack so a 5-minute scheduler does not slip a whole tick
    if (nxt and remaining > CREDIT_FLOOR
            and now - get_meta(db, "odds_at") >= poll_interval(nxt - now) - 60):
        data = fetch(db, f"/sports/{SPORT}/odds", markets="h2h",
                     oddsFormat="decimal", bookmakers=",".join(BOOKS))
        save_odds(db, data, now)
        set_meta(db, "odds_at", now)
        for e in data:
            if iso_to_ts(e["commence_time"]) > now:
                for message in detect(db, e["id"], now):
                    alert(message)

    pending = db.execute("""SELECT COUNT(*) FROM events WHERE result IS NULL
        AND kickoff BETWEEN ? AND ?""", (now - 3 * 86400, now - int(2.5 * 3600))).fetchone()[0]
    if pending and remaining > 2 and now - get_meta(db, "scores_at") >= 86400:
        grade(db, fetch(db, f"/sports/{SPORT}/scores", daysFrom=3))   # 2 credits
        set_meta(db, "scores_at", now)
    db.commit()

def report(db):
    rows = db.execute("""SELECT s.pattern, s.outcome, s.price, e.result, e.id, e.kickoff
        FROM signals s JOIN events e ON e.id=s.event_id WHERE e.result IS NOT NULL""").fetchall()
    stats = {}
    for pattern, outcome, price, result, event_id, kickoff in rows:
        st = stats.setdefault(pattern, {"n": 0, "won": 0, "profit": 0.0, "clv": []})
        st["n"] += 1
        st["won"] += outcome == result
        st["profit"] += price - 1 if outcome == result else -1
        close = db.execute("""SELECT MAX(ts) FROM snapshots WHERE event_id=? AND book=?""",
                           (event_id, SHARP)).fetchone()[0]
        if close and kickoff - close <= 30 * 60:        # a real closing line only
            fair = fair_probs(prices_at(db, event_id, close).get(SHARP))
            if fair and outcome in fair:
                st["clv"].append(price * fair[outcome] - 1)
    if not stats:
        print("No graded signals yet.")
    for pattern, st in stats.items():
        clv = f"{sum(st['clv']) / len(st['clv']):+.1%} (n={len(st['clv'])})" if st["clv"] else "n/a"
        note = "  [too few to judge]" if st["n"] < 100 else ""
        print(f"{pattern:14} n={st['n']:<4} won={st['won'] / st['n']:.0%} "
              f"ROI={st['profit'] / st['n']:+.1%} CLV={clv}{note}")
    print("Credits left:", int(get_meta(db, "remaining", 500)))

if __name__ == "__main__":
    command = sys.argv[1] if len(sys.argv) > 1 else "once"
    database = connect()
    if command == "report":
        report(database)
    elif command == "once":
        cycle(database)
    elif command == "loop":
        while True:
            try:
                cycle(database)
            except Exception as err:     # keep collecting through network drops
                database.rollback()
                print("cycle failed:", type(err).__name__, err)
            time.sleep(300)
    else:
        sys.exit(__doc__)
