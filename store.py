import sqlite3, json, time, os
from config import DB_PATH, PDF_DIR

def db():
    c = sqlite3.connect(DB_PATH, check_same_thread=False)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA journal_mode=WAL")
    return c

def init():
    os.makedirs(PDF_DIR, exist_ok=True)
    with db() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS sources(
            id INTEGER PRIMARY KEY, admin_id INTEGER, url TEXT, token TEXT,
            map_json TEXT, created REAL);
        CREATE TABLE IF NOT EXISTS devices(
            src INTEGER, did TEXT, raw TEXT, phone TEXT, otp TEXT, otp_ts REAL,
            aadhaar_status TEXT DEFAULT 'new', name TEXT, aadhaar_no TEXT,
            dob TEXT, gender TEXT, pwd TEXT, eid TEXT, pdf TEXT,
            lic_status TEXT DEFAULT 'new', lic_note TEXT, updated REAL,
            PRIMARY KEY(src, did));
        """)

def add_source(admin_id, url, token=None):
    with db() as c:
        cur = c.execute("INSERT INTO sources(admin_id,url,token,created) VALUES(?,?,?,?)",
                        (admin_id, url, token, time.time()))
        return cur.lastrowid

def set_map(src, mapping):
    with db() as c:
        c.execute("UPDATE sources SET map_json=? WHERE id=?", (json.dumps(mapping), src))

def get_map(src):
    with db() as c:
        r = c.execute("SELECT map_json FROM sources WHERE id=?", (src,)).fetchone()
        return json.loads(r["map_json"]) if r and r["map_json"] else None

def sources(admin_id=None):
    q, a = ("SELECT * FROM sources", ()) if admin_id is None else \
           ("SELECT * FROM sources WHERE admin_id=?", (admin_id,))
    with db() as c: return c.execute(q, a).fetchall()

def upsert_device(src, did, raw: dict, phone, otp):
    now = time.time()
    with db() as c:
        c.execute("INSERT INTO devices(src,did,raw,phone,otp,otp_ts,updated) VALUES(?,?,?,?,?,?,?) "
                  "ON CONFLICT(src,did) DO UPDATE SET raw=excluded.raw,"
                  "phone=COALESCE(excluded.phone,phone),"
                  "otp=CASE WHEN excluded.otp IS NOT NULL AND excluded.otp<>devices.otp "
                  "THEN excluded.otp ELSE devices.otp END,"
                  "otp_ts=CASE WHEN excluded.otp IS NOT NULL AND excluded.otp<>devices.otp "
                  "THEN excluded.otp_ts ELSE devices.otp_ts END, updated=excluded.updated",
                  (src, did, json.dumps(raw), phone, otp, now if otp else None, now))

def device(src, did):
    with db() as c:
        return c.execute("SELECT * FROM devices WHERE src=? AND did=?", (src, did)).fetchone()

def devices(src, limit=10, offset=0):
    with db() as c:
        return c.execute("SELECT * FROM devices WHERE src=? ORDER BY updated DESC LIMIT ? OFFSET ?",
                         (src, limit, offset)).fetchall()

def count(src):
    with db() as c:
        return c.execute("SELECT COUNT(*) n FROM devices WHERE src=?", (src,)).fetchone()["n"]

def save_aadhaar(src, did, **kw):
    kw["aadhaar_status"] = kw.pop("status", "ok")
    cols = ",".join(f"{k}=?" for k in kw)
    with db() as c:
        c.execute(f"UPDATE devices SET {cols}, updated=? WHERE src=? AND did=?",
                  (*kw.values(), time.time(), src, did))

def save_lic(src, did, status, note=""):
    with db() as c:
        c.execute("UPDATE devices SET lic_status=?, lic_note=?, updated=? WHERE src=? AND did=?",
                  (status, note, time.time(), src, did))
