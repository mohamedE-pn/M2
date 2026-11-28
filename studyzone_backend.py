#!/usr/bin/env python3
"""
StudyZone backend v2 (stdlib only).

Pipeline for every teacher channel:
  1. LIVE: a background job checks every SYNC_MINUTES for new uploads (YouTube Data API).
           Optional real-time push via YouTube PubSubHubbub (needs PUBLIC_URL over HTTPS).
  2. SPLIT: each new video is cut into parts:
           - chapter timestamps in the description (00:00 الدرس الأول: ...), if present
           - otherwise the whole video (if its title matches a lesson) or fixed windows
  3. PLACE: each part is matched to a lesson in curriculum.json (subject > chapter > lesson).
           Parts that cannot be matched confidently are marked "unplaced" for review.
  4. SERVE: JSON API + the web app at "/".

Run:
  export YOUTUBE_API_KEY=...          # required for live sync
  export PUBLIC_URL=https://your.site # optional, enables real-time push
  python3 studyzone_backend.py --port 8080
Demo (no key, no network):
  python3 studyzone_backend.py --demo --port 8080
"""
import argparse
import json
import os
import re
import sqlite3
import sys
import threading
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.environ.get("STUDYZONE_DB", "/tmp/studyzone.db" if os.environ.get("VERCEL") else os.path.join(HERE, "studyzone.db"))
CURRICULUM_PATH = os.environ.get("STUDYZONE_CURRICULUM", os.path.join(HERE, "curriculum.json"))
WEB_PATH = os.environ.get("STUDYZONE_WEB", os.path.join(HERE, "..", "studyzone.html"))
YT_KEY = os.environ.get("YOUTUBE_API_KEY", "")
PUBLIC_URL = os.environ.get("PUBLIC_URL", "").rstrip("/")
SYNC_MINUTES = float(os.environ.get("SYNC_MINUTES", "15"))
SEGMENT_SECONDS = int(os.environ.get("SEGMENT_SECONDS", "600"))
MATCH_THRESHOLD = float(os.environ.get("MATCH_THRESHOLD", "0.5"))
YT = "https://www.googleapis.com/youtube/v3"
HUB = "https://pubsubhubbub.appspot.com/subscribe"
ADMIN_TOKEN = os.environ.get("ADMIN_TOKEN", "")
CRON_SECRET = os.environ.get("CRON_SECRET", "")          # Vercel Cron sends: Authorization: Bearer <CRON_SECRET>
TURSO_URL = os.environ.get("TURSO_URL", "")              # e.g. libsql://xxx.turso.io (use https:// form)
TURSO_TOKEN = os.environ.get("TURSO_TOKEN", "")
ON_VERCEL = bool(os.environ.get("VERCEL"))


def log(*a):
    print(datetime.now().strftime("%H:%M:%S"), *a, file=sys.stderr, flush=True)


# ------------------------------------------------------------------ database
SCHEMA = """
CREATE TABLE IF NOT EXISTS curriculum (
  id TEXT PRIMARY KEY, subject TEXT, subject_name TEXT,
  chapter TEXT, chapter_title TEXT, title TEXT, norm TEXT, position INTEGER
);
CREATE TABLE IF NOT EXISTS teachers (
  channel_id TEXT PRIMARY KEY, name TEXT, subject TEXT, last_sync TEXT
);
CREATE TABLE IF NOT EXISTS candidates (
  channel_id TEXT PRIMARY KEY, name TEXT, description TEXT, query TEXT,
  subject TEXT, status TEXT, found_at TEXT
);
CREATE TABLE IF NOT EXISTS videos (
  id TEXT PRIMARY KEY, channel_id TEXT, title TEXT, description TEXT,
  duration_s INTEGER, published_at TEXT, thumbnail TEXT,
  kind TEXT, status TEXT, synced_at TEXT
);
CREATE TABLE IF NOT EXISTS segments (
  id INTEGER PRIMARY KEY AUTOINCREMENT, video_id TEXT, idx INTEGER,
  title TEXT, start_s INTEGER, end_s INTEGER,
  lesson_id TEXT, score REAL, status TEXT
);
CREATE INDEX IF NOT EXISTS idx_videos_channel ON videos(channel_id);
CREATE INDEX IF NOT EXISTS idx_segments_video ON segments(video_id);
CREATE INDEX IF NOT EXISTS idx_segments_lesson ON segments(lesson_id);
"""


class _Row:
    def __init__(self, cols, vals):
        self._cols, self._vals = cols, vals

    def __getitem__(self, k):
        return self._vals[k] if isinstance(k, int) else self._vals[self._cols.index(k)]

    def keys(self):
        return list(self._cols)

    def __iter__(self):
        return iter(self._vals)


class _Cursor:
    def __init__(self, cols, rows, rowcount):
        self._rows = [_Row(cols, r) for r in rows]
        self.rowcount = rowcount

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def __iter__(self):
        return iter(self._rows)


def _enc(v):
    if v is None:
        return {"type": "null"}
    if isinstance(v, bool):
        return {"type": "integer", "value": str(int(v))}
    if isinstance(v, int):
        return {"type": "integer", "value": str(v)}
    if isinstance(v, float):
        return {"type": "float", "value": v}
    return {"type": "text", "value": str(v)}


def _dec(v):
    t = v.get("type")
    if t == "null":
        return None
    if t == "integer":
        return int(v["value"])
    if t == "float":
        return float(v["value"])
    return v.get("value")


class TursoConn:
    """Minimal sqlite-like connection over Turso's HTTP pipeline API (no extra packages)."""

    def __init__(self, url, token):
        self.url = url.replace("libsql://", "https://").rstrip("/")
        self.token = token

    def _pipeline(self, stmts):
        body = {"requests": [{"type": "execute", "stmt": st} for st in stmts] + [{"type": "close"}]}
        req = urllib.request.Request(self.url + "/v2/pipeline", data=json.dumps(body).encode("utf-8"),
                                     method="POST", headers={"Authorization": "Bearer " + self.token,
                                                             "Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=30) as r:
            data = json.loads(r.read().decode("utf-8"))
        out = []
        for res in data["results"]:
            if res.get("type") == "error":
                raise RuntimeError(res.get("error", {}).get("message", "turso error"))
            resp = res.get("response", {})
            if resp.get("type") == "execute":
                out.append(resp["result"])
        return out

    def execute(self, sql, args=()):
        res = self._pipeline([{"sql": sql, "args": [_enc(a) for a in args]}])[0]
        cols = [c["name"] for c in res.get("cols", [])]
        rows = [[_dec(v) for v in r] for r in res.get("rows", [])]
        return _Cursor(cols, rows, res.get("affected_row_count", 0))

    def executescript(self, script):
        stmts = [{"sql": x.strip(), "args": []} for x in script.split(";") if x.strip()]
        if stmts:
            self._pipeline(stmts)

    def commit(self):
        pass  # every statement is auto-committed over HTTP

    def close(self):
        pass


def db():
    if TURSO_URL:
        conn = TursoConn(TURSO_URL, TURSO_TOKEN)
        conn.executescript(SCHEMA)
        return conn
    conn = sqlite3.connect(DB_PATH, check_same_thread=False, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA)
    return conn


# ------------------------------------------------------------------ text matching
TASHKEEL = re.compile(r"[\u064B-\u065F\u0670]")
GENERIC = {"درس", "دروس", "شرح", "مراجعه", "فيديو", "حل", "مقدمه", "تمرين", "تمارين"}


def norm(s):
    s = TASHKEEL.sub("", s or "").lower()
    s = re.sub("[إأآ]", "ا", s).replace("ى", "ي").replace("ة", "ه").replace("ؤ", "و").replace("ئ", "ي")
    return re.sub(r"[^\w\s]", " ", s)


def tokens(s):
    out = set()
    for w in norm(s).split():
        if w.startswith("ال") and len(w) > 3:
            w = w[2:]
        if w and not w.isdigit() and w not in GENERIC:
            out.add(w)
    return out


REVIEW_RE = re.compile(r"مراجع|شامل|ملخص|امتحان|revision|review", re.I)


def is_review_title(title):
    return bool(REVIEW_RE.search(title or ""))


def match_lesson(conn, text):
    """Return (lesson_id, score). lesson_id is None if there is no confident single match."""
    t = tokens(text)
    if not t:
        return None, 0.0
    scored = []
    for row in conn.execute("SELECT id, title FROM curriculum"):
        lt = tokens(row["title"])
        if lt:
            scored.append((len(t & lt) / len(lt), row["id"]))
    if not scored:
        return None, 0.0
    scored.sort(reverse=True)
    best, bid = scored[0]
    if best < MATCH_THRESHOLD:
        return None, best
    if len(scored) > 1 and scored[1][0] == best:
        return None, best  # ambiguous: two lessons fit equally well
    return bid, best


# ------------------------------------------------------------------ splitting
def parse_iso8601_duration(s):
    m = re.match(r"^P(?:(\d+)D)?T?(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?$", s or "")
    if not m:
        return 0
    d, h, mi, se = (int(x) if x else 0 for x in m.groups())
    return d * 86400 + h * 3600 + mi * 60 + se


def parse_timestamp(t):
    total = 0
    for p in t.split(":"):
        total = total * 60 + int(p)
    return total


TS_RE = re.compile(r"^\s*((?:\d{1,2}:)?\d{1,2}:\d{2})\s*[-–:]?\s*(.+)$")


def chapters_from_description(desc, duration):
    """YouTube chapters: lines starting with a timestamp; must start at 00:00 and have 3+ entries."""
    found = []
    for line in (desc or "").splitlines():
        m = TS_RE.match(line)
        if m:
            found.append((parse_timestamp(m.group(1)), m.group(2).strip()))
    if len(found) < 2 or found[0][0] != 0:
        return []
    found = sorted(set(found))
    segs = []
    for i, (start, title) in enumerate(found):
        end = found[i + 1][0] if i + 1 < len(found) else duration
        if end > start:
            segs.append({"title": title, "start_s": start, "end_s": end})
    return segs


def fixed_segments(duration):
    if duration <= 0:
        return []
    segs, n, start = [], 1, 0
    while start < duration:
        end = min(start + SEGMENT_SECONDS, duration)
        segs.append({"title": f"الجزء {n}", "start_s": start, "end_s": end})
        start, n = end, n + 1
    return segs


def split_video(conn, v):
    """Decide the parts of a video. Returns a list of {title, start_s, end_s}."""
    chapters = chapters_from_description(v["description"], v["duration_s"])
    if chapters:
        return chapters
    if not is_review_title(v["title"]):
        lid, _ = match_lesson(conn, v["title"])
        if lid:  # a single-lesson video: keep it whole
            return [{"title": v["title"], "start_s": 0, "end_s": v["duration_s"]}]
    return fixed_segments(v["duration_s"])


# ------------------------------------------------------------------ YouTube (live)
def yt_get(path, params):
    if not YT_KEY:
        raise RuntimeError("YOUTUBE_API_KEY is not set")
    url = f"{YT}/{path}?{urllib.parse.urlencode(dict(params, key=YT_KEY))}"
    with urllib.request.urlopen(url, timeout=30) as r:
        return json.loads(r.read().decode("utf-8"))


def fetch_new_ids(channel_id, known):
    """Newest uploads first; stop at the first video we already have."""
    ch = yt_get("channels", {"part": "contentDetails", "id": channel_id})
    if not ch.get("items"):
        raise RuntimeError(f"channel not found: {channel_id}")
    uploads = ch["items"][0]["contentDetails"]["relatedPlaylists"]["uploads"]
    new, token = [], None
    while True:
        p = {"part": "contentDetails", "playlistId": uploads, "maxResults": 50}
        if token:
            p["pageToken"] = token
        page = yt_get("playlistItems", p)
        for it in page.get("items", []):
            vid = it["contentDetails"]["videoId"]
            if vid in known:
                return new
            new.append(vid)
        token = page.get("nextPageToken")
        if not token:
            return new


def fetch_details(ids):
    out = []
    for i in range(0, len(ids), 50):
        batch = yt_get("videos", {"part": "snippet,contentDetails", "id": ",".join(ids[i:i + 50])})
        for v in batch.get("items", []):
            sn = v["snippet"]
            out.append({
                "id": v["id"], "channel_id": sn.get("channelId", ""),
                "title": sn.get("title", ""), "description": sn.get("description", ""),
                "duration_s": parse_iso8601_duration(v["contentDetails"].get("duration")),
                "published_at": sn.get("publishedAt", ""),
                "thumbnail": (sn.get("thumbnails", {}).get("high") or {}).get("url", ""),
            })
    return out


# ------------------------------------------------------------------ store + place
def store_video(conn, channel_id, v):
    """Split a video into parts, place each part into the curriculum, and save everything."""
    parts = split_video(conn, v)
    results = []
    for i, p in enumerate(parts):
        lid, score = match_lesson(conn, p["title"])
        if lid is None and len(parts) == 1:
            lid, score = match_lesson(conn, v["title"])
        results.append((i, p, lid, score))

    placed = sum(1 for r in results if r[2])
    if results and placed == len(results):
        status = "placed"
    elif placed:
        status = "partial"
    else:
        status = "unplaced"
    kind = "review" if (is_review_title(v["title"]) or len(parts) > 1) else "lesson"

    conn.execute(
        "INSERT OR REPLACE INTO videos (id, channel_id, title, description, duration_s, published_at, "
        "thumbnail, kind, status, synced_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
        (v["id"], channel_id, v["title"], v["description"], v["duration_s"], v["published_at"],
         v.get("thumbnail", ""), kind, status, datetime.now(timezone.utc).isoformat()),
    )
    conn.execute("DELETE FROM segments WHERE video_id = ?", (v["id"],))
    for i, p, lid, score in results:
        conn.execute(
            "INSERT INTO segments (video_id, idx, title, start_s, end_s, lesson_id, score, status) "
            "VALUES (?,?,?,?,?,?,?,?)",
            (v["id"], i, p["title"], p["start_s"], p["end_s"], lid, round(score, 2),
             "placed" if lid else "unplaced"),
        )
    return status


_lock = threading.Lock()


def sync_channel(channel_id):
    """Pull only NEW uploads of a channel, split and place them. Returns number of new videos."""
    with _lock:
        conn = db()
        try:
            known = {r[0] for r in conn.execute("SELECT id FROM videos WHERE channel_id=?", (channel_id,))}
            ids = fetch_new_ids(channel_id, known)
            new_videos = [v for v in fetch_details(ids) if v["id"] not in known]
            for v in new_videos:
                store_video(conn, channel_id, v)
            conn.execute("UPDATE teachers SET last_sync=? WHERE channel_id=?",
                         (datetime.now(timezone.utc).isoformat(), channel_id))
            conn.commit()
            if new_videos:
                log(f"[sync] {channel_id}: {len(new_videos)} new video(s)")
            return len(new_videos)
        finally:
            conn.close()


def sync_all():
    conn = db()
    ids = [r[0] for r in conn.execute("SELECT channel_id FROM teachers")]
    conn.close()
    total, errors = 0, []
    for cid in ids:
        try:
            total += sync_channel(cid)
        except Exception as e:  # one bad channel must not stop the others
            errors.append({"channel": cid, "error": str(e)})
            log(f"[sync] {cid} failed: {e}")
    return total, errors


def process_video_ids(ids):
    """Used by YouTube push notifications: fetch and store specific videos."""
    with _lock:
        conn = db()
        try:
            for v in fetch_details(ids):
                if not v["channel_id"]:
                    continue
                conn.execute("INSERT OR IGNORE INTO teachers (channel_id, name, subject) VALUES (?,?,?)",
                             (v["channel_id"], v["channel_id"], ""))
                store_video(conn, v["channel_id"], v)
            conn.commit()
        finally:
            conn.close()


def scheduler():
    while True:
        time.sleep(SYNC_MINUTES * 60)
        try:
            total, _ = sync_all()
            log(f"[scheduler] sync done, {total} new video(s)")
        except Exception as e:
            log(f"[scheduler] error: {e}")


def subscribe_push(channel_id):
    if not PUBLIC_URL:
        raise RuntimeError("PUBLIC_URL is not set")
    data = urllib.parse.urlencode({
        "hub.callback": f"{PUBLIC_URL}/api/youtube/push",
        "hub.topic": f"https://www.youtube.com/xml/feeds/videos.xml?channel_id={channel_id}",
        "hub.mode": "subscribe", "hub.verify": "async",
    }).encode()
    with urllib.request.urlopen(urllib.request.Request(HUB, data=data), timeout=30) as r:
        return r.status


# ------------------------------------------------------------------ candidate review
def search_channels(query, subject=""):
    """Find channels by keyword (YouTube search). New ones are stored as 'pending' for review."""
    data = yt_get("search", {"part": "snippet", "type": "channel", "q": query,
                             "maxResults": 25, "relevanceLanguage": "ar"})
    conn = db()
    known = {r[0] for r in conn.execute("SELECT channel_id FROM teachers")}
    added = 0
    for it in data.get("items", []):
        cid = it["snippet"].get("channelId") or it.get("id", {}).get("channelId")
        if not cid or cid in known:
            continue
        cur = conn.execute(
            "INSERT OR IGNORE INTO candidates (channel_id, name, description, query, subject, status, found_at) "
            "VALUES (?,?,?,?,?,'pending',?)",
            (cid, it["snippet"].get("channelTitle", ""), it["snippet"].get("description", ""),
             query, subject, datetime.now(timezone.utc).isoformat()))
        added += cur.rowcount
    conn.commit()
    conn.close()
    return added


def approve_candidate(channel_id, subject=None):
    conn = db()
    row = conn.execute("SELECT * FROM candidates WHERE channel_id=?", (channel_id,)).fetchone()
    if not row:
        conn.close()
        raise LookupError("candidate not found")
    conn.execute("INSERT OR REPLACE INTO teachers (channel_id, name, subject) VALUES (?,?,?)",
                 (channel_id, row["name"], subject or row["subject"] or ""))
    conn.execute("UPDATE candidates SET status='approved' WHERE channel_id=?", (channel_id,))
    conn.commit()
    conn.close()
    return sync_channel(channel_id)


def reject_candidate(channel_id):
    conn = db()
    cur = conn.execute("UPDATE candidates SET status='rejected' WHERE channel_id=?", (channel_id,))
    conn.commit()
    conn.close()
    if cur.rowcount == 0:
        raise LookupError("candidate not found")


# ------------------------------------------------------------------ curriculum
DEFAULT_CURRICULUM = {
    "subjects": [
        {"id": "physics", "name": "الفيزياء", "chapters": [
            {"id": "ph1", "title": "الكهرباء", "lessons": [{"id": "ph-ohm", "title": "قانون أوم"}]},
            {"id": "ph2", "title": "الحركة", "lessons": [
                {"id": "ph-n1", "title": "قانون نيوتن الاول"},
                {"id": "ph-n2", "title": "قانون نيوتن الثاني"}]}]},
        {"id": "math", "name": "الرياضيات", "chapters": [
            {"id": "m1", "title": "التفاضل", "lessons": [{"id": "m-deriv", "title": "المشتقات"}]}]},
    ]
}


def load_curriculum():
    if os.path.exists(CURRICULUM_PATH):
        with open(CURRICULUM_PATH, encoding="utf-8") as f:
            cur = json.load(f)
    else:
        cur = DEFAULT_CURRICULUM
    conn = db()
    conn.execute("DELETE FROM curriculum")
    pos = 0
    for s in cur["subjects"]:
        for c in s["chapters"]:
            for l in c["lessons"]:
                pos += 1
                conn.execute("INSERT INTO curriculum VALUES (?,?,?,?,?,?,?,?)",
                             (l["id"], s["id"], s["name"], c["id"], c["title"], l["title"],
                              " ".join(sorted(tokens(l["title"]))), pos))
    conn.commit()
    conn.close()


def seed_demo():
    conn = db()
    for t in ("segments", "videos", "teachers"):
        conn.execute(f"DELETE FROM {t}")
    conn.execute("INSERT INTO teachers (channel_id, name, subject) VALUES ('UC_demo_phys','أ. أحمد (demo)','physics')")
    conn.execute("INSERT INTO teachers (channel_id, name, subject) VALUES ('UC_demo_math','أ. سارة (demo)','math')")
    conn.commit()
    samples = [
        ("UC_demo_phys", {"id": "vid_ohm", "title": "قانون أوم", "description": "",
                          "duration_s": 900, "published_at": "2026-10-01T10:00:00Z", "thumbnail": ""}),
        ("UC_demo_phys", {"id": "vid_review", "title": "مراجعة الكهرباء والحركة",
                          "description": "00:00 الدرس الأول: قانون أوم\n06:00 الدرس الثاني: قانون نيوتن الثاني\n"
                                         "12:00 مقدمة الشغل والطاقة",
                          "duration_s": 1500, "published_at": "2026-10-10T10:00:00Z", "thumbnail": ""}),
        ("UC_demo_math", {"id": "vid_deriv", "title": "المشتقات", "description": "",
                          "duration_s": 780, "published_at": "2026-10-05T10:00:00Z", "thumbnail": ""}),
    ]
    for ch, v in samples:
        store_video(conn, ch, v)
    conn.commit()
    conn.close()


# ------------------------------------------------------------------ HTTP
class Handler(BaseHTTPRequestHandler):
    def _send(self, code, payload, ctype="application/json; charset=utf-8"):
        body = payload if isinstance(payload, bytes) else json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _is_admin(self):
        if not ADMIN_TOKEN:  # no token configured = open (development only)
            return True
        if CRON_SECRET and self.headers.get("Authorization", "") == "Bearer " + CRON_SECRET:
            return True
        return self.headers.get("X-Admin-Token", "") == ADMIN_TOKEN

    def _require_admin(self):
        if self._is_admin():
            return True
        self._send(401, {"error": "admin token required"})
        return False

    def _query(self):
        u = urllib.parse.urlparse(self.path)
        return u, dict(urllib.parse.parse_qsl(u.query))

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-Admin-Token")
        self.end_headers()

    def do_GET(self):
        u, q = self._query()
        if u.path in ("/", "/index.html", "/studyzone.html"):
            if not os.path.exists(WEB_PATH):
                return self._send(404, {"error": "web app not found", "expected": WEB_PATH})
            with open(WEB_PATH, "rb") as f:
                return self._send(200, f.read(), "text/html; charset=utf-8")
        if u.path == "/api/sync":
            if not self._is_admin():
                return self._send(401, {"error": "admin token or cron secret required"})
            total, errors = sync_all()
            return self._send(200, {"new_videos": total, "errors": errors})

        if u.path == "/api/youtube/push":  # PubSubHubbub verification handshake
            return self._send(200, q.get("hub.challenge", "").encode("utf-8"), "text/plain; charset=utf-8")
        if not u.path.startswith("/api/"):
            return self._send(404, {"error": "not found"})
        conn = db()
        try:
            return self._get_api(conn, u, q)
        finally:
            conn.close()

    def _get_api(self, conn, u, q):
        if u.path == "/api/teachers":
            rows = conn.execute("SELECT channel_id, name, subject, last_sync FROM teachers ORDER BY name").fetchall()
            return self._send(200, [dict(r) for r in rows])

        if u.path in ("/api/candidates", "/api/unplaced") and not self._is_admin():
            return self._send(401, {"error": "admin token required"})

        if u.path == "/api/candidates":
            status = q.get("status", "pending")
            rows = conn.execute("SELECT channel_id, name, description, query, subject, status, found_at "
                                "FROM candidates WHERE status=? ORDER BY found_at DESC", (status,)).fetchall()
            return self._send(200, [dict(r) for r in rows])

        if u.path == "/api/curriculum":
            tree = {}
            for r in conn.execute("SELECT * FROM curriculum ORDER BY position").fetchall():
                s = tree.setdefault(r["subject"], {"id": r["subject"], "name": r["subject_name"], "chapters": {}})
                c = s["chapters"].setdefault(r["chapter"], {"id": r["chapter"], "title": r["chapter_title"], "lessons": []})
                c["lessons"].append({"id": r["id"], "title": r["title"]})
            return self._send(200, [dict(s, chapters=list(s["chapters"].values())) for s in tree.values()])

        if u.path == "/api/videos":
            sql = ("SELECT v.id, v.title, v.duration_s, v.thumbnail, v.published_at, v.kind, v.status, "
                   "t.name AS teacher, t.subject FROM videos v JOIN teachers t ON t.channel_id = v.channel_id WHERE 1=1")
            args = []
            if q.get("subject"):
                sql += " AND t.subject = ?"
                args.append(q["subject"])
            if q.get("teacher"):
                sql += " AND v.channel_id = ?"
                args.append(q["teacher"])
            sql += " ORDER BY v.published_at DESC LIMIT 200"
            return self._send(200, [dict(r) for r in conn.execute(sql, args).fetchall()])

        m = re.match(r"^/api/videos/([^/]+)$", u.path)
        if m:
            v = conn.execute("SELECT * FROM videos WHERE id = ?", (m.group(1),)).fetchone()
            if not v:
                return self._send(404, {"error": "video not found"})
            segs = conn.execute(
                "SELECT idx, title, start_s, end_s, lesson_id, status FROM segments WHERE video_id=? ORDER BY idx",
                (m.group(1),)).fetchall()
            out = dict(v)
            out.pop("description", None)
            out["segments"] = [dict(s) for s in segs]
            return self._send(200, out)

        m = re.match(r"^/api/lessons/([^/]+)/parts$", u.path)
        if m:  # every placed part of this lesson, across all videos, oldest first
            rows = conn.execute(
                "SELECT s.id AS segment_id, s.title, s.start_s, s.end_s, v.id AS video_id, "
                "v.title AS video_title, v.published_at FROM segments s JOIN videos v ON v.id = s.video_id "
                "WHERE s.lesson_id = ? ORDER BY v.published_at", (m.group(1),)).fetchall()
            return self._send(200, [dict(r) for r in rows])

        if u.path == "/api/unplaced":
            rows = conn.execute(
                "SELECT s.id AS segment_id, s.title, s.start_s, s.end_s, s.score, v.id AS video_id, "
                "v.title AS video_title FROM segments s JOIN videos v ON v.id = s.video_id "
                "WHERE s.status='unplaced' ORDER BY v.published_at").fetchall()
            return self._send(200, [dict(r) for r in rows])

        return self._send(404, {"error": "not found"})

    def do_POST(self):
        u, q = self._query()
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""

        if u.path == "/api/youtube/push":  # real-time notification from YouTube
            try:
                root = ET.fromstring(body)
            except ET.ParseError:
                return self._send(400, {"error": "bad xml"})
            ns = {"atom": "http://www.w3.org/2005/Atom", "yt": "http://www.youtube.com/xml/schemas/2015"}
            ids = [e.find("yt:videoId", ns).text for e in root.findall("atom:entry", ns)
                   if e.find("yt:videoId", ns) is not None]
            if ids:
                threading.Thread(target=process_video_ids, args=(ids,), daemon=True).start()
            return self._send(204, b"", "text/plain")

        admin_paths = ("/api/sync", "/api/ingest", "/api/placement", "/api/youtube/subscribe", "/api/candidates/search")
        if (u.path in admin_paths or u.path.startswith("/api/candidates/")) and not self._require_admin():
            return

        if u.path == "/api/sync":
            try:
                total, errors = sync_all()
                return self._send(200, {"new_videos": total, "errors": errors})
            except Exception as e:
                return self._send(502, {"error": str(e)})

        if u.path == "/api/ingest":
            if not q.get("channel"):
                return self._send(400, {"error": "channel is required"})
            conn = db()
            conn.execute("INSERT OR IGNORE INTO teachers (channel_id, name, subject) VALUES (?,?,?)",
                         (q["channel"], q.get("teacher") or q["channel"], q.get("subject", "")))
            conn.execute("UPDATE teachers SET name=?, subject=? WHERE channel_id=? AND ? != ''",
                         (q.get("teacher") or q["channel"], q.get("subject", ""), q["channel"], q.get("subject", "")))
            conn.commit()
            conn.close()
            try:
                result = {"channel": q["channel"], "new_videos": sync_channel(q["channel"])}
            except Exception as e:
                return self._send(502, {"error": str(e)})
            if PUBLIC_URL:
                try:
                    subscribe_push(q["channel"])
                    result["push"] = "subscribed"
                except Exception as e:
                    result["push"] = f"not subscribed: {e}"
            return self._send(200, result)

        if u.path == "/api/placement":  # manual fix: put a part into a lesson
            seg, lesson = q.get("segment"), q.get("lesson")
            if not seg or not lesson:
                return self._send(400, {"error": "segment and lesson are required"})
            conn = db()
            conn.execute("UPDATE segments SET lesson_id=?, status='placed', score=1 WHERE id=?", (lesson, seg))
            conn.execute("""UPDATE videos SET status = CASE
                WHEN (SELECT COUNT(*) FROM segments s WHERE s.video_id = videos.id AND s.status='unplaced') = 0
                THEN 'placed' ELSE 'partial' END
                WHERE id = (SELECT video_id FROM segments WHERE id=?)""", (seg,))
            conn.commit()
            conn.close()
            return self._send(200, {"ok": True})

        if u.path == "/api/candidates/search":
            if not q.get("q"):
                return self._send(400, {"error": "q is required"})
            try:
                return self._send(200, {"added": search_channels(q["q"], q.get("subject", ""))})
            except Exception as e:
                return self._send(502, {"error": str(e)})

        m = re.match(r"^/api/candidates/([^/]+)/(approve|reject)$", u.path)
        if m:
            cid, action = m.group(1), m.group(2)
            try:
                if action == "approve":
                    return self._send(200, {"channel": cid, "new_videos": approve_candidate(cid, q.get("subject"))})
                reject_candidate(cid)
                return self._send(200, {"channel": cid, "status": "rejected"})
            except LookupError as e:
                return self._send(404, {"error": str(e)})
            except Exception as e:
                return self._send(502, {"error": str(e)})

        if u.path == "/api/youtube/subscribe":
            try:
                return self._send(200, {"status": subscribe_push(q["channel"])})
            except Exception as e:
                return self._send(400, {"error": str(e)})

        return self._send(404, {"error": "not found"})

    def log_message(self, fmt, *args):
        pass


def main():
    if not ADMIN_TOKEN:
        log("WARNING: ADMIN_TOKEN is not set; admin endpoints are open. Set it before deploying.")
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--demo", action="store_true", help="seed demo data (no network needed)")
    ap.add_argument("--no-sync", action="store_true", help="do not start the live sync job")
    args = ap.parse_args()

    load_curriculum()
    if args.demo:
        seed_demo()
        log("demo data seeded")
    if not args.no_sync and not ON_VERCEL:  # on Vercel, Cron calls /api/sync instead
        threading.Thread(target=scheduler, daemon=True).start()
        log(f"live sync every {SYNC_MINUTES} min" + ("" if YT_KEY else " (no YOUTUBE_API_KEY: sync will fail)"))
    log(f"StudyZone API on http://localhost:{args.port}  db={DB_PATH}")
    ThreadingHTTPServer(("", args.port), Handler).serve_forever()


if __name__ == "__main__":
    main()
