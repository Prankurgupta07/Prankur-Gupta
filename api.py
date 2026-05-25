# api.py — StaffingOps v3 backend (FastAPI + SSE)
# SQLite locally, PostgreSQL on Railway (DATABASE_URL env var)

import asyncio, json, os, smtplib, datetime
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from typing import Optional, List, Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

# ── Config ─────────────────────────────────────────────────────────────────────

_DATABASE_URL = os.environ.get('DATABASE_URL', '')
if _DATABASE_URL.startswith('postgres://'):
    _DATABASE_URL = _DATABASE_URL.replace('postgres://', 'postgresql://', 1)

USE_PG = bool(_DATABASE_URL)
PH = '%s' if USE_PG else '?'

HTML = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'index.html')
DB   = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'staffiq.db')

SMTP_HOST = os.environ.get('SMTP_HOST', '')
SMTP_PORT = int(os.environ.get('SMTP_PORT', 587))
SMTP_USER = os.environ.get('SMTP_USER', '')
SMTP_PASS = os.environ.get('SMTP_PASS', '')
SMTP_FROM = os.environ.get('SMTP_FROM', SMTP_USER)

# Comma-separated list of admin addresses that receive new-request notifications.
# e.g. NOTIFY_EMAIL=admin@example.com,ops@example.com
NOTIFY_EMAIL = os.environ.get('NOTIFY_EMAIL', '')

DB_BROWSER_KEY = os.environ.get('DB_BROWSER_KEY', '')

SCHEMA_VER = 3

# ── App ────────────────────────────────────────────────────────────────────────

app = FastAPI()
app.add_middleware(CORSMiddleware, allow_origins=['*'], allow_methods=['*'], allow_headers=['*'])

_sse_queues: List[asyncio.Queue] = []
_loop: Optional[asyncio.AbstractEventLoop] = None
_DB_INIT_ERROR: Optional[str] = None

# ── DB helpers ─────────────────────────────────────────────────────────────────

def get_db():
    if USE_PG:
        import psycopg2, psycopg2.extras
        return psycopg2.connect(_DATABASE_URL, cursor_factory=psycopg2.extras.RealDictCursor)
    import sqlite3
    con = sqlite3.connect(DB)
    con.row_factory = sqlite3.Row
    con.execute('PRAGMA foreign_keys = ON')
    return con

def db_execute(con, sql, params=()):
    if USE_PG:
        cur = con.cursor()
        cur.execute(sql, params)
        return cur
    return con.execute(sql, params)

def db_insert(con, sql, params=()):
    if USE_PG:
        cur = con.cursor()
        cur.execute(sql + ' RETURNING id', params)
        return cur.fetchone()['id']
    cur = con.execute(sql, params)
    return cur.lastrowid

def db_rows(cur):
    return [dict(r) for r in cur.fetchall()]

def db_one(cur):
    r = cur.fetchone()
    return dict(r) if r else None

def now_ts():
    return datetime.datetime.now().strftime('%Y-%m-%d %H:%M')

def init_db():
    con = get_db()
    try:
        try:
            row = db_one(db_execute(con, 'SELECT version FROM schema_version LIMIT 1'))
            if row and row.get('version', 0) >= SCHEMA_VER:
                # Schema is current — apply additive migrations
                try:
                    if USE_PG:
                        cur2 = con.cursor()
                        cur2.execute('ALTER TABLE consultants ADD COLUMN IF NOT EXISTS email TEXT')
                        cur2.execute("ALTER TABLE consultants ADD COLUMN IF NOT EXISTS weekly_hours TEXT DEFAULT '{}'")
                        cur2.execute("""
                            CREATE TABLE IF NOT EXISTS staffing (
                                consultant_name TEXT PRIMARY KEY,
                                assigned_hours  FLOAT DEFAULT 0,
                                projects        TEXT DEFAULT '[]',
                                uploaded_at     TIMESTAMP DEFAULT NOW()
                            )""")
                        cur2.execute("""
                            CREATE TABLE IF NOT EXISTS raw_team (
                                id          SERIAL PRIMARY KEY,
                                filename    TEXT,
                                row_data    TEXT,
                                uploaded_at TIMESTAMP DEFAULT NOW()
                            )""")
                        cur2.execute("""
                            CREATE TABLE IF NOT EXISTS raw_staffing_csv (
                                id          SERIAL PRIMARY KEY,
                                filename    TEXT,
                                row_data    TEXT,
                                uploaded_at TIMESTAMP DEFAULT NOW()
                            )""")
                        cur2.execute("""
                            CREATE TABLE IF NOT EXISTS stage_team (
                                id          SERIAL PRIMARY KEY,
                                filename    TEXT,
                                row_data    TEXT,
                                uploaded_at TIMESTAMP DEFAULT NOW()
                            )""")
                        cur2.execute("""
                            CREATE TABLE IF NOT EXISTS stage_staffing (
                                id          SERIAL PRIMARY KEY,
                                filename    TEXT,
                                row_data    TEXT,
                                uploaded_at TIMESTAMP DEFAULT NOW()
                            )""")
                        cur2.execute("""
                            CREATE TABLE IF NOT EXISTS proposals (
                                id               SERIAL PRIMARY KEY,
                                request_id       INTEGER NOT NULL,
                                role_key         TEXT NOT NULL,
                                slot_index       INTEGER DEFAULT 0,
                                consultant_id    TEXT NOT NULL,
                                consultant_name  TEXT,
                                consultant_email TEXT,
                                status           TEXT NOT NULL,
                                staged_by        TEXT,
                                staged_by_email  TEXT,
                                staged_at        TIMESTAMP,
                                sent_at          TIMESTAMP,
                                pm_decided_by    TEXT,
                                pm_decided_by_email TEXT,
                                pm_decided_at    TIMESTAMP,
                                pm_comment       TEXT,
                                reject_reason    TEXT,
                                finalized_by     TEXT,
                                finalized_by_email TEXT,
                                finalized_at     TIMESTAMP,
                                created_at       TIMESTAMP DEFAULT NOW()
                            )""")
                        cur2.execute("""
                            CREATE TABLE IF NOT EXISTS staffing_weekly (
                                id              SERIAL PRIMARY KEY,
                                consultant_name TEXT NOT NULL,
                                week_key        TEXT NOT NULL,
                                week_start      TEXT,
                                hours           FLOAT DEFAULT 0,
                                UNIQUE(consultant_name, week_key)
                            )""")
                    else:
                        try: con.execute('ALTER TABLE consultants ADD COLUMN email TEXT')
                        except Exception: pass
                        try: con.execute("ALTER TABLE consultants ADD COLUMN weekly_hours TEXT DEFAULT '{}'")
                        except Exception: pass
                        con.execute("""
                            CREATE TABLE IF NOT EXISTS staffing (
                                consultant_name TEXT PRIMARY KEY,
                                assigned_hours  REAL DEFAULT 0,
                                projects        TEXT DEFAULT '[]',
                                uploaded_at     TEXT DEFAULT (datetime('now'))
                            )""")
                        con.execute("""
                            CREATE TABLE IF NOT EXISTS raw_team (
                                id INTEGER PRIMARY KEY AUTOINCREMENT,
                                filename TEXT,
                                row_data TEXT,
                                uploaded_at TEXT DEFAULT (datetime('now'))
                            )""")
                        con.execute("""
                            CREATE TABLE IF NOT EXISTS raw_staffing_csv (
                                id INTEGER PRIMARY KEY AUTOINCREMENT,
                                filename TEXT,
                                row_data TEXT,
                                uploaded_at TEXT DEFAULT (datetime('now'))
                            )""")
                        con.execute("""
                            CREATE TABLE IF NOT EXISTS stage_team (
                                id INTEGER PRIMARY KEY AUTOINCREMENT,
                                filename TEXT,
                                row_data TEXT,
                                uploaded_at TEXT DEFAULT (datetime('now'))
                            )""")
                        con.execute("""
                            CREATE TABLE IF NOT EXISTS stage_staffing (
                                id INTEGER PRIMARY KEY AUTOINCREMENT,
                                filename TEXT,
                                row_data TEXT,
                                uploaded_at TEXT DEFAULT (datetime('now'))
                            )""")
                        con.execute("""
                            CREATE TABLE IF NOT EXISTS proposals (
                                id INTEGER PRIMARY KEY AUTOINCREMENT,
                                request_id INTEGER NOT NULL,
                                role_key TEXT NOT NULL,
                                slot_index INTEGER DEFAULT 0,
                                consultant_id TEXT NOT NULL,
                                consultant_name TEXT,
                                consultant_email TEXT,
                                status TEXT NOT NULL,
                                staged_by TEXT,
                                staged_by_email TEXT,
                                staged_at TEXT,
                                sent_at TEXT,
                                pm_decided_by TEXT,
                                pm_decided_by_email TEXT,
                                pm_decided_at TEXT,
                                pm_comment TEXT,
                                reject_reason TEXT,
                                finalized_by TEXT,
                                finalized_by_email TEXT,
                                finalized_at TEXT,
                                created_at TEXT DEFAULT (datetime('now'))
                            )""")
                        con.execute("""
                            CREATE TABLE IF NOT EXISTS staffing_weekly (
                                id INTEGER PRIMARY KEY AUTOINCREMENT,
                                consultant_name TEXT NOT NULL,
                                week_key TEXT NOT NULL,
                                week_start TEXT,
                                hours REAL DEFAULT 0,
                                UNIQUE(consultant_name, week_key)
                            )""")
                    con.commit()
                except Exception:
                    try: con.rollback()
                    except Exception: pass
                return
        except Exception:
            try:
                con.rollback()
            except Exception:
                pass

        if USE_PG:
            cur = con.cursor()
            for stmt in [
                'DROP TABLE IF EXISTS audit_log CASCADE',
                'DROP TABLE IF EXISTS assignments CASCADE',
                'DROP TABLE IF EXISTS requests CASCADE',
                'DROP TABLE IF EXISTS consultants CASCADE',
                'DROP TABLE IF EXISTS schema_version CASCADE',
            ]:
                cur.execute(stmt)
            cur.execute('CREATE TABLE schema_version (version INTEGER)')
            cur.execute('INSERT INTO schema_version VALUES (%s)', (SCHEMA_VER,))
            cur.execute("""
                CREATE TABLE requests (
                    id               SERIAL PRIMARY KEY,
                    requester        TEXT,
                    requester_email  TEXT,
                    manager          TEXT NOT NULL,
                    manager_email    TEXT,
                    project          TEXT NOT NULL,
                    code             TEXT,
                    type             TEXT,
                    shore            TEXT,
                    location         TEXT,
                    start_date       TEXT,
                    end_date         TEXT,
                    notes            TEXT,
                    headcount        TEXT DEFAULT '{}',
                    role_statuses    TEXT DEFAULT '{}',
                    status           TEXT DEFAULT 'Pending',
                    created_at       TIMESTAMP DEFAULT NOW()
                )""")
            cur.execute("""
                CREATE TABLE consultants (
                    id               TEXT PRIMARY KEY,
                    name             TEXT NOT NULL,
                    email            TEXT,
                    designation      TEXT,
                    location         TEXT,
                    shore            TEXT DEFAULT 'Offshore',
                    weekly_capacity  INTEGER DEFAULT 40,
                    assigned_hours   FLOAT DEFAULT 0,
                    free_hours       FLOAT DEFAULT 40,
                    projects         TEXT DEFAULT '[]',
                    weekly_hours     TEXT DEFAULT '{}',
                    updated_at       TIMESTAMP DEFAULT NOW()
                )""")
            cur.execute("""
                CREATE TABLE audit_log (
                    id               SERIAL PRIMARY KEY,
                    ts               TEXT,
                    admin            TEXT,
                    admin_email      TEXT,
                    action           TEXT,
                    consultant       TEXT,
                    consultant_email TEXT,
                    role             TEXT,
                    project          TEXT,
                    code             TEXT,
                    type             TEXT,
                    hrs              INTEGER DEFAULT 0,
                    start_date       TEXT,
                    end_date         TEXT,
                    requester        TEXT,
                    requester_email  TEXT,
                    status           TEXT,
                    reject_reason    TEXT,
                    created_at       TIMESTAMP DEFAULT NOW()
                )""")
            cur.execute("""
                CREATE TABLE staffing (
                    consultant_name TEXT PRIMARY KEY,
                    assigned_hours  FLOAT DEFAULT 0,
                    projects        TEXT DEFAULT '[]',
                    uploaded_at     TIMESTAMP DEFAULT NOW()
                )""")
            cur.execute("""
                CREATE TABLE raw_team (
                    id          SERIAL PRIMARY KEY,
                    filename    TEXT,
                    row_data    TEXT,
                    uploaded_at TIMESTAMP DEFAULT NOW()
                )""")
            cur.execute("""
                CREATE TABLE raw_staffing_csv (
                    id          SERIAL PRIMARY KEY,
                    filename    TEXT,
                    row_data    TEXT,
                    uploaded_at TIMESTAMP DEFAULT NOW()
                )""")
            cur.execute("""
                CREATE TABLE stage_team (
                    id          SERIAL PRIMARY KEY,
                    filename    TEXT,
                    row_data    TEXT,
                    uploaded_at TIMESTAMP DEFAULT NOW()
                )""")
            cur.execute("""
                CREATE TABLE stage_staffing (
                    id          SERIAL PRIMARY KEY,
                    filename    TEXT,
                    row_data    TEXT,
                    uploaded_at TIMESTAMP DEFAULT NOW()
                )""")
            cur.execute("""
                CREATE TABLE proposals (
                    id               SERIAL PRIMARY KEY,
                    request_id       INTEGER NOT NULL,
                    role_key         TEXT NOT NULL,
                    slot_index       INTEGER DEFAULT 0,
                    consultant_id    TEXT NOT NULL,
                    consultant_name  TEXT,
                    consultant_email TEXT,
                    status           TEXT NOT NULL,
                    staged_by        TEXT,
                    staged_by_email  TEXT,
                    staged_at        TIMESTAMP,
                    sent_at          TIMESTAMP,
                    pm_decided_by    TEXT,
                    pm_decided_by_email TEXT,
                    pm_decided_at    TIMESTAMP,
                    pm_comment       TEXT,
                    reject_reason    TEXT,
                    finalized_by     TEXT,
                    finalized_by_email TEXT,
                    finalized_at     TIMESTAMP,
                    created_at       TIMESTAMP DEFAULT NOW()
                )""")
            cur.execute("""
                CREATE TABLE staffing_weekly (
                    id              SERIAL PRIMARY KEY,
                    consultant_name TEXT NOT NULL,
                    week_key        TEXT NOT NULL,
                    week_start      TEXT,
                    hours           FLOAT DEFAULT 0,
                    UNIQUE(consultant_name, week_key)
                )""")
        else:
            con.executescript("""
                DROP TABLE IF EXISTS audit_log;
                DROP TABLE IF EXISTS assignments;
                DROP TABLE IF EXISTS requests;
                DROP TABLE IF EXISTS consultants;
                DROP TABLE IF EXISTS schema_version;

                CREATE TABLE schema_version (version INTEGER);
                INSERT INTO schema_version VALUES (3);

                CREATE TABLE requests (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    requester TEXT, requester_email TEXT,
                    manager TEXT NOT NULL, manager_email TEXT,
                    project TEXT NOT NULL, code TEXT, type TEXT,
                    shore TEXT, location TEXT, start_date TEXT, end_date TEXT,
                    notes TEXT, headcount TEXT DEFAULT '{}',
                    role_statuses TEXT DEFAULT '{}',
                    status TEXT DEFAULT 'Pending',
                    created_at TEXT DEFAULT (datetime('now'))
                );

                CREATE TABLE consultants (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL, email TEXT, designation TEXT, location TEXT,
                    shore TEXT DEFAULT 'Offshore',
                    weekly_capacity INTEGER DEFAULT 40,
                    assigned_hours REAL DEFAULT 0,
                    free_hours REAL DEFAULT 40,
                    projects TEXT DEFAULT '[]',
                    weekly_hours TEXT DEFAULT '{}',
                    updated_at TEXT DEFAULT (datetime('now'))
                );

                CREATE TABLE audit_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts TEXT, admin TEXT, admin_email TEXT, action TEXT,
                    consultant TEXT, consultant_email TEXT, role TEXT,
                    project TEXT, code TEXT, type TEXT,
                    hrs INTEGER DEFAULT 0, start_date TEXT, end_date TEXT,
                    requester TEXT, requester_email TEXT,
                    status TEXT, reject_reason TEXT,
                    created_at TEXT DEFAULT (datetime('now'))
                );

                CREATE TABLE staffing (
                    consultant_name TEXT PRIMARY KEY,
                    assigned_hours  REAL DEFAULT 0,
                    projects        TEXT DEFAULT '[]',
                    uploaded_at     TEXT DEFAULT (datetime('now'))
                );

                CREATE TABLE raw_team (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    filename TEXT,
                    row_data TEXT,
                    uploaded_at TEXT DEFAULT (datetime('now'))
                );

                CREATE TABLE raw_staffing_csv (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    filename TEXT,
                    row_data TEXT,
                    uploaded_at TEXT DEFAULT (datetime('now'))
                );

                CREATE TABLE stage_team (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    filename TEXT,
                    row_data TEXT,
                    uploaded_at TEXT DEFAULT (datetime('now'))
                );

                CREATE TABLE stage_staffing (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    filename TEXT,
                    row_data TEXT,
                    uploaded_at TEXT DEFAULT (datetime('now'))
                );

                CREATE TABLE proposals (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    request_id INTEGER NOT NULL,
                    role_key TEXT NOT NULL,
                    slot_index INTEGER DEFAULT 0,
                    consultant_id TEXT NOT NULL,
                    consultant_name TEXT,
                    consultant_email TEXT,
                    status TEXT NOT NULL,
                    staged_by TEXT,
                    staged_by_email TEXT,
                    staged_at TEXT,
                    sent_at TEXT,
                    pm_decided_by TEXT,
                    pm_decided_by_email TEXT,
                    pm_decided_at TEXT,
                    pm_comment TEXT,
                    reject_reason TEXT,
                    finalized_by TEXT,
                    finalized_by_email TEXT,
                    finalized_at TEXT,
                    created_at TEXT DEFAULT (datetime('now'))
                );

                CREATE TABLE staffing_weekly (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    consultant_name TEXT NOT NULL,
                    week_key TEXT NOT NULL,
                    week_start TEXT,
                    hours REAL DEFAULT 0,
                    UNIQUE(consultant_name, week_key)
                );
            """)
        con.commit()
    finally:
        con.close()

# ── Email ──────────────────────────────────────────────────────────────────────

def send_email(to, subject, body_html, body_text=None):
    if not to:
        return
    if not SMTP_HOST:
        print(f'\nMOCK EMAIL\n  To: {to}\n  Subject: {subject}\n  Body: {body_text or body_html[:200]}\n')
        return
    try:
        msg = MIMEMultipart('alternative')
        msg['Subject'] = subject
        msg['From']    = SMTP_FROM
        msg['To']      = to
        if body_text:
            msg.attach(MIMEText(body_text, 'plain'))
        msg.attach(MIMEText(body_html, 'html'))
        with smtplib.SMTP(SMTP_HOST, SMTP_PORT) as s:
            s.starttls()
            s.login(SMTP_USER, SMTP_PASS)
            s.sendmail(SMTP_FROM, [to], msg.as_string())
        print(f'Email sent → {to}: {subject}')
    except Exception as e:
        print(f'Email error ({to}): {e}')

def email_propose(req, consultant, rkey, admin_name, admin_email):
    subject = f"Staffing proposal for {rkey} — {req['project']}"
    body_html = f"""
<p>Hi {req.get('requester', '')},</p>
<p>I am writing to propose <strong>{consultant['name']}</strong>
({consultant.get('designation', '')}, {consultant.get('location', '')})
for the <strong>{rkey}</strong> role on project
<strong>{req['project']}</strong> ({req.get('code', '')}).</p>
<p><strong>Period:</strong> {req.get('start_date', '')} – {req.get('end_date', '')}<br>
<strong>Availability:</strong> {consultant.get('free_hours', 0)}h free per week</p>
<p>Please log in to StaffingOps to confirm or reject this proposal.</p>
<p>Regards,<br>{admin_name} &middot; {admin_email}</p>
"""
    send_email(req.get('requester_email', ''), subject, body_html)

def email_confirmed(consultant_name, consultant_email, req, rkey):
    subject = f"Confirmed: you are assigned to {req['project']}"
    body_html = f"""
<p>Hi {consultant_name},</p>
<p>Your assignment to <strong>{rkey}</strong> on project
<strong>{req['project']}</strong> ({req.get('code', '')}) has been confirmed.</p>
<p><strong>Period:</strong> {req.get('start_date', '')} – {req.get('end_date', '')}</p>
<p>Regards,<br>StaffingOps</p>
"""
    send_email(consultant_email, subject, body_html)

def email_request_submitted(rid, body):
    """Notify every address in NOTIFY_EMAIL when a new staffing request is created."""
    if not NOTIFY_EMAIL:
        return
    headcount = body.headcount or {}
    roles_html = ''.join(
        f'<tr><td style="padding:4px 8px;border:1px solid #ddd">{role}</td>'
        f'<td style="padding:4px 8px;border:1px solid #ddd;text-align:center">{cnt}</td></tr>'
        for role, cnt in headcount.items() if cnt
    )
    roles_section = (
        f'<table style="border-collapse:collapse;margin-top:8px">'
        f'<thead><tr>'
        f'<th style="padding:4px 8px;border:1px solid #ddd;background:#f5f5f5">Role</th>'
        f'<th style="padding:4px 8px;border:1px solid #ddd;background:#f5f5f5">Headcount</th>'
        f'</tr></thead><tbody>{roles_html}</tbody></table>'
        if roles_html else '<p style="color:#888">No roles specified.</p>'
    )
    subject = f'[StaffingOps] New request #{rid} — {body.project}'
    body_html = f"""
<p>A new staffing request has been submitted.</p>
<table style="border-collapse:collapse;margin-bottom:12px">
  <tr><td style="padding:4px 8px;font-weight:600;color:#555">Request ID</td><td style="padding:4px 8px">#{rid}</td></tr>
  <tr><td style="padding:4px 8px;font-weight:600;color:#555">Project</td><td style="padding:4px 8px">{body.project}</td></tr>
  <tr><td style="padding:4px 8px;font-weight:600;color:#555">Code</td><td style="padding:4px 8px">{body.code or '—'}</td></tr>
  <tr><td style="padding:4px 8px;font-weight:600;color:#555">Type</td><td style="padding:4px 8px">{body.type or '—'}</td></tr>
  <tr><td style="padding:4px 8px;font-weight:600;color:#555">Shore</td><td style="padding:4px 8px">{body.shore or '—'}</td></tr>
  <tr><td style="padding:4px 8px;font-weight:600;color:#555">Location</td><td style="padding:4px 8px">{body.location or '—'}</td></tr>
  <tr><td style="padding:4px 8px;font-weight:600;color:#555">Period</td><td style="padding:4px 8px">{body.start or '—'} – {body.end or '—'}</td></tr>
  <tr><td style="padding:4px 8px;font-weight:600;color:#555">Manager</td><td style="padding:4px 8px">{body.manager} {('&lt;' + body.managerEmail + '&gt;') if body.managerEmail else ''}</td></tr>
  <tr><td style="padding:4px 8px;font-weight:600;color:#555">Requester</td><td style="padding:4px 8px">{body.requester or '—'} {('&lt;' + body.requesterEmail + '&gt;') if body.requesterEmail else ''}</td></tr>
  <tr><td style="padding:4px 8px;font-weight:600;color:#555">Notes</td><td style="padding:4px 8px">{body.notes or '—'}</td></tr>
</table>
<p><strong>Roles requested:</strong></p>
{roles_section}
<p style="margin-top:16px;color:#888;font-size:12px">Sent by StaffingOps</p>
"""
    for addr in (a.strip() for a in NOTIFY_EMAIL.split(',') if a.strip()):
        send_email(addr, subject, body_html)

# ── SSE broadcast ──────────────────────────────────────────────────────────────

def broadcast_sync(event: str):
    if _loop is None:
        return
    asyncio.run_coroutine_threadsafe(_broadcast(event), _loop)

async def _broadcast(event: str):
    for q in list(_sse_queues):
        await q.put(event)

# ── Startup ────────────────────────────────────────────────────────────────────

@app.on_event('startup')
async def startup():
    global _loop, _DB_INIT_ERROR
    _loop = asyncio.get_running_loop()
    try:
        await _loop.run_in_executor(None, init_db)
        print(f'Database : {"PostgreSQL" if USE_PG else DB}')
        print(f'Schema   : v{SCHEMA_VER}')
        print(f'Email    : {"SMTP via " + SMTP_HOST if SMTP_HOST else "Mock (console only)"}')
    except Exception as e:
        _DB_INIT_ERROR = str(e)
        print(f'ERROR: DB init failed — {e}')

# ── Pydantic models ────────────────────────────────────────────────────────────

class CreateRequestBody(BaseModel):
    requester: Optional[str] = None
    requesterEmail: Optional[str] = None
    manager: str
    managerEmail: Optional[str] = None
    project: str
    code: Optional[str] = None
    type: Optional[str] = None
    shore: Optional[str] = None
    location: Optional[str] = None
    start: Optional[str] = None
    end: Optional[str] = None
    notes: Optional[str] = None
    headcount: Optional[Any] = {}

# ── Routes ─────────────────────────────────────────────────────────────────────

@app.get('/health')
def health():
    return {
        'status': 'error' if _DB_INIT_ERROR else 'ok',
        'db': 'postgresql' if USE_PG else 'sqlite',
        'schema': SCHEMA_VER,
        'smtp': bool(SMTP_HOST),
        'error': _DB_INIT_ERROR,
    }

@app.post('/api/admin/reinit')
def admin_reinit(request: Request):
    """Re-run init_db without restarting the pod. Useful after a manual DB wipe.
    Auth: same DB_BROWSER_KEY query param as the /db page."""
    key = request.query_params.get('key', '')
    if not DB_BROWSER_KEY or key != DB_BROWSER_KEY:
        raise HTTPException(status_code=403, detail='Forbidden')
    global _DB_INIT_ERROR
    try:
        init_db()
        _DB_INIT_ERROR = None
        return {'status': 'reinitialized'}
    except Exception as e:
        import traceback; traceback.print_exc()
        _DB_INIT_ERROR = str(e)
        raise HTTPException(status_code=500, detail=str(e))

@app.get('/')
@app.get('/index.html')
async def serve_index():
    return FileResponse(HTML)

@app.get('/api/stream')
async def sse_stream():
    q: asyncio.Queue = asyncio.Queue()
    _sse_queues.append(q)

    async def gen():
        try:
            while True:
                try:
                    event = await asyncio.wait_for(q.get(), timeout=20)
                    yield f'event: {event}\ndata: {{}}\n\n'
                except asyncio.TimeoutError:
                    yield ': keepalive\n\n'
        finally:
            if q in _sse_queues:
                _sse_queues.remove(q)

    return StreamingResponse(gen(), media_type='text/event-stream', headers={
        'Cache-Control': 'no-cache',
        'X-Accel-Buffering': 'no',
    })

@app.get('/api/requests')
def get_requests():
    """Returns requests with role_statuses populated as arrays of slot objects from proposals table."""
    con = get_db()
    try:
        rows = db_rows(db_execute(con, 'SELECT * FROM requests ORDER BY created_at DESC'))
        # Group proposals by request_id, then by role_key
        props = db_rows(db_execute(con, 'SELECT * FROM proposals ORDER BY request_id, role_key, slot_index'))
        prop_by_req = {}
        for p in props:
            req_id = p['request_id']
            prop_by_req.setdefault(req_id, {}).setdefault(p['role_key'], []).append({
                'id':              p['id'],
                'status':          p['status'],
                'consultantId':    p['consultant_id'],
                'consultantName':  p['consultant_name'],
                'consultantEmail': p['consultant_email'],
                'stagedBy':        p['staged_by'],
                'stagedByEmail':   p['staged_by_email'],
                'stagedAt':        str(p['staged_at']) if p['staged_at'] else '',
                'sentAt':          str(p['sent_at']) if p['sent_at'] else '',
                'pmDecidedBy':     p['pm_decided_by'],
                'pmDecidedByEmail':p['pm_decided_by_email'],
                'pmDecidedAt':     str(p['pm_decided_at']) if p['pm_decided_at'] else '',
                'pmComment':       p['pm_comment'],
                'rejectReason':    p['reject_reason'],
                'finalizedBy':     p['finalized_by'],
                'finalizedByEmail':p['finalized_by_email'],
                'finalizedAt':     str(p['finalized_at']) if p['finalized_at'] else '',
            })
        for r in rows:
            r['headcount']     = json.loads(r.get('headcount') or '{}')
            r['role_statuses'] = prop_by_req.get(r['id'], {})
        return rows
    finally:
        con.close()

@app.post('/api/requests', status_code=201)
def create_request(body: CreateRequestBody):
    con = get_db()
    try:
        rid = db_insert(con, f"""
            INSERT INTO requests
              (requester, requester_email, manager, manager_email,
               project, code, type, shore, location,
               start_date, end_date, notes, headcount)
            VALUES ({PH},{PH},{PH},{PH},{PH},{PH},{PH},{PH},{PH},{PH},{PH},{PH},{PH})
        """, (
            body.requester, body.requesterEmail,
            body.manager,   body.managerEmail,
            body.project,   body.code,
            body.type,      body.shore,
            body.location,  body.start,
            body.end,       body.notes,
            json.dumps(body.headcount or {})
        ))
        con.commit()
        broadcast_sync('request_created')
        email_request_submitted(rid, body)
        return {'id': rid, 'status': 'created'}
    except Exception as e:
        import traceback; traceback.print_exc()
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        con.close()

def _apply_staffing_to_consultants(con):
    """Update consultant assigned_hours/free_hours/projects/weekly_hours from stored staffing tables."""
    if USE_PG:
        cur = con.cursor()
        cur.execute("""
            UPDATE consultants c
            SET assigned_hours = s.assigned_hours,
                free_hours     = c.weekly_capacity - s.assigned_hours,
                projects       = s.projects
            FROM staffing s
            WHERE LOWER(c.name) = LOWER(s.consultant_name)
        """)
    else:
        rows = db_rows(con.execute('SELECT * FROM staffing'))
        for s in rows:
            con.execute(
                f'UPDATE consultants SET assigned_hours={PH}, free_hours=weekly_capacity-{PH}, projects={PH} WHERE LOWER(name)=LOWER({PH})',
                (s['assigned_hours'], s['assigned_hours'], s['projects'], s['consultant_name']))
    # Re-build weekly_hours JSON from staffing_weekly table
    rows = db_rows(db_execute(con, 'SELECT consultant_name, week_key, hours FROM staffing_weekly'))
    buckets = {}
    for r in rows:
        buckets.setdefault(r['consultant_name'], {})[r['week_key']] = r['hours']
    for name, wmap in buckets.items():
        db_execute(con,
            f'UPDATE consultants SET weekly_hours={PH} WHERE LOWER(name)=LOWER({PH})',
            (json.dumps(wmap), name))

def _copy_raw_to_stage(con, raw_table, stage_table):
    """Mirror raw_* rows into stage_* — full replace each upload."""
    db_execute(con, f'DELETE FROM {stage_table}')
    db_execute(con, f'INSERT INTO {stage_table} (filename, row_data, uploaded_at) SELECT filename, row_data, uploaded_at FROM {raw_table}')

def _slug(name: str) -> str:
    s = name.lower().replace(' ', '_')
    return ''.join(ch for ch in s if ch.isalnum() or ch == '_')

def _process_team_from_stage(con):
    """Read stage_team JSON rows → build consultants table. Returns count."""
    rows = db_rows(db_execute(con, 'SELECT row_data FROM stage_team'))
    members = []
    seen_ids = set()
    for row in rows:
        rd = row.get('row_data')
        if not rd:
            continue
        try:
            data = json.loads(rd) if isinstance(rd, str) else rd
        except Exception:
            continue
        first = last = ''
        location = 'Gurgaon'
        designation = 'Associate'
        email = ''
        shore = 'Offshore'
        for k, v in data.items():
            kl = str(k).lower()
            sv = str(v if v is not None else '').strip()
            if 'first' in kl:
                first = sv
            elif 'last name' in kl:
                last = sv
            elif 'location' in kl:
                if sv: location = sv
            elif 'designation' in kl:
                if sv: designation = sv
            elif 'email' in kl:
                email = sv
            elif kl == 'shore' or kl == 'onshore/offshore':
                if sv: shore = sv
        name = (first + ' ' + last).strip()
        if len(name) < 2:
            continue
        cid = _slug(name)
        if cid in seen_ids:
            continue
        seen_ids.add(cid)
        members.append((cid, name, email, designation, location, shore))

    if USE_PG:
        cur = con.cursor()
        cur.execute('DELETE FROM consultants')
        for cid, name, email, desg, loc, shore in members:
            cur.execute(f"""
                INSERT INTO consultants
                  (id, name, email, designation, location, shore,
                   weekly_capacity, assigned_hours, free_hours, projects)
                VALUES ({PH},{PH},{PH},{PH},{PH},{PH},40,0,40,'[]')
            """, (cid, name, email, desg, loc, shore))
    else:
        con.execute('DELETE FROM consultants')
        for cid, name, email, desg, loc, shore in members:
            con.execute(f"""
                INSERT INTO consultants
                  (id, name, email, designation, location, shore,
                   weekly_capacity, assigned_hours, free_hours, projects)
                VALUES ({PH},{PH},{PH},{PH},{PH},{PH},40,0,40,'[]')
            """, (cid, name, email, desg, loc, shore))
    return len(members)

def _iso_week_key(date_str: str):
    """Return ('YYYY-Www', 'YYYY-MM-DD' Monday) for a date string, or (None, None)."""
    if not date_str:
        return None, None
    try:
        d = datetime.date.fromisoformat(date_str[:10])
    except Exception:
        try:
            d = datetime.datetime.strptime(date_str[:10], '%m/%d/%Y').date()
        except Exception:
            return None, None
    iso = d.isocalendar()
    monday = d - datetime.timedelta(days=d.weekday())
    return f'{iso[0]}-W{iso[1]:02d}', monday.isoformat()

def _process_staffing_from_stage(con):
    """Read stage_staffing JSON rows → aggregate per consultant → staffing table.
    Also computes per-ISO-week buckets (Monday-based) into staffing_weekly and
    consultants.weekly_hours JSON. Returns processed-consultant count."""
    import re
    rows = db_rows(db_execute(con, 'SELECT row_data FROM stage_staffing'))
    wk = {}
    weekly = {}   # weekly[name][week_key] = hours
    week_start_lookup = {}  # week_key -> 'YYYY-MM-DD' Monday
    for row in rows:
        rd = row.get('row_data')
        if not rd:
            continue
        try:
            data = json.loads(rd) if isinstance(rd, str) else rd
        except Exception:
            continue
        et   = str(data.get('Entry Type', '') or '').strip()
        pt   = str(data.get('Project Type', '') or '').strip()
        cl   = str(data.get('Client', '') or '').strip()
        name = str(data.get('Team Member', '') or '').strip()
        try:
            sh = float(data.get('Scheduled (hours)', 0) or 0)
        except (ValueError, TypeError):
            sh = 0.0
        if et != 'Future' or pt != 'Confirmed' or sh <= 0 or cl in ('Blue Matter', '[none]') or not name:
            continue
        date = str(data.get('Date', '') or '').strip()
        if name not in wk:
            wk[name] = {'dates': set(), 'totalHrs': 0.0, 'projects': {}}
        wk[name]['dates'].add(date)
        wk[name]['totalHrs'] += sh
        # Per-week bucket
        wk_key, monday = _iso_week_key(date)
        if wk_key:
            week_start_lookup[wk_key] = monday
            if name not in weekly:
                weekly[name] = {}
            weekly[name][wk_key] = weekly[name].get(wk_key, 0.0) + sh
        proj = str(data.get('Project', '') or '').strip()
        code = str(data.get('Project Code', '') or '').split('.')[0]
        if proj:
            key = code + proj
            if key not in wk[name]['projects']:
                clean = re.sub(r'^\d+\s*', '', proj)[:55]
                wk[name]['projects'][key] = {'client': cl, 'project': clean, 'code': code, 'hours': 0.0}
            wk[name]['projects'][key]['hours'] += sh

    staffing_rows = []
    for name, d in wk.items():
        wd = len(d['dates']) or 1
        assigned = round((d['totalHrs'] / wd) * 5, 1)
        projects = sorted(d['projects'].values(), key=lambda p: p['hours'], reverse=True)[:5]
        staffing_rows.append((name, assigned, json.dumps(projects)))

    # Build weekly insert tuples + per-consultant weekly_hours JSON map
    weekly_rows = []
    weekly_json_per_name = {}
    for name, buckets in weekly.items():
        weekly_json_per_name[name] = {wk_key: round(h, 1) for wk_key, h in buckets.items()}
        for wk_key, h in buckets.items():
            weekly_rows.append((name, wk_key, week_start_lookup.get(wk_key, ''), round(h, 1)))

    if USE_PG:
        cur = con.cursor()
        cur.execute('DELETE FROM staffing')
        for r in staffing_rows:
            cur.execute(f'INSERT INTO staffing (consultant_name, assigned_hours, projects) VALUES ({PH},{PH},{PH})', r)
        cur.execute('DELETE FROM staffing_weekly')
        if weekly_rows:
            import psycopg2.extras
            psycopg2.extras.execute_values(
                cur,
                'INSERT INTO staffing_weekly (consultant_name, week_key, week_start, hours) VALUES %s',
                weekly_rows
            )
    else:
        con.execute('DELETE FROM staffing')
        con.executemany(f'INSERT INTO staffing (consultant_name, assigned_hours, projects) VALUES ({PH},{PH},{PH})', staffing_rows)
        con.execute('DELETE FROM staffing_weekly')
        con.executemany(
            f'INSERT INTO staffing_weekly (consultant_name, week_key, week_start, hours) VALUES ({PH},{PH},{PH},{PH})',
            weekly_rows
        )
    # Update consultants.weekly_hours JSON cache
    for name, buckets in weekly_json_per_name.items():
        db_execute(con,
            f'UPDATE consultants SET weekly_hours={PH} WHERE LOWER(name)=LOWER({PH})',
            (json.dumps(buckets), name))
    return len(staffing_rows)

@app.get('/api/staffing')
def get_staffing():
    con = get_db()
    try:
        rows = db_rows(db_execute(con, 'SELECT * FROM staffing ORDER BY assigned_hours DESC'))
        for r in rows:
            r['projects'] = json.loads(r.get('projects') or '[]')
        return rows
    finally:
        con.close()

@app.post('/api/staffing')
def save_staffing(body: dict):
    """Pipeline: raw_staffing_csv → stage_staffing → staffing (processed)."""
    raw_rows = body.get('raw_rows', [])
    filename = body.get('filename', '')
    con = get_db()
    try:
        if USE_PG:
            import psycopg2.extras
            cur = con.cursor()
            cur.execute('DELETE FROM raw_staffing_csv')
            if raw_rows:
                psycopg2.extras.execute_values(
                    cur,
                    'INSERT INTO raw_staffing_csv (filename, row_data) VALUES %s',
                    [(filename, json.dumps(r, ensure_ascii=False)) for r in raw_rows]
                )
        else:
            con.execute('DELETE FROM raw_staffing_csv')
            if raw_rows:
                con.executemany(
                    f'INSERT INTO raw_staffing_csv (filename, row_data) VALUES ({PH},{PH})',
                    [(filename, json.dumps(r, ensure_ascii=False)) for r in raw_rows]
                )
        _copy_raw_to_stage(con, 'raw_staffing_csv', 'stage_staffing')
        processed = _process_staffing_from_stage(con)
        _apply_staffing_to_consultants(con)
        con.commit()
        broadcast_sync('consultants_updated')
        return {'raw_saved': len(raw_rows), 'staged': len(raw_rows), 'processed': processed}
    except Exception as e:
        import traceback; traceback.print_exc()
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        con.close()

@app.post('/api/raw-team')
async def save_raw_team(request: Request):
    body = await request.json()
    rows = body.get('rows', [])
    filename = body.get('filename', '')
    con = get_db()
    try:
        if USE_PG:
            import psycopg2.extras
            cur = con.cursor()
            cur.execute('DELETE FROM raw_team')
            if rows:
                psycopg2.extras.execute_values(
                    cur,
                    'INSERT INTO raw_team (filename, row_data) VALUES %s',
                    [(filename, json.dumps(r, ensure_ascii=False)) for r in rows]
                )
        else:
            con.execute('DELETE FROM raw_team')
            con.executemany(
                f'INSERT INTO raw_team (filename, row_data) VALUES ({PH},{PH})',
                [(filename, json.dumps(r, ensure_ascii=False)) for r in rows]
            )
        con.commit()
        return {'saved': len(rows)}
    except Exception as e:
        import traceback; traceback.print_exc()
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        con.close()

@app.post('/api/raw-staffing')
async def save_raw_staffing(request: Request):
    body = await request.json()
    rows = body.get('rows', [])
    filename = body.get('filename', '')
    con = get_db()
    try:
        if USE_PG:
            import psycopg2.extras
            cur = con.cursor()
            cur.execute('DELETE FROM raw_staffing_csv')
            if rows:
                psycopg2.extras.execute_values(
                    cur,
                    'INSERT INTO raw_staffing_csv (filename, row_data) VALUES %s',
                    [(filename, json.dumps(r, ensure_ascii=False)) for r in rows]
                )
        else:
            con.execute('DELETE FROM raw_staffing_csv')
            con.executemany(
                f'INSERT INTO raw_staffing_csv (filename, row_data) VALUES ({PH},{PH})',
                [(filename, json.dumps(r, ensure_ascii=False)) for r in rows]
            )
        con.commit()
        return {'saved': len(rows)}
    except Exception as e:
        import traceback; traceback.print_exc()
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        con.close()

@app.get('/api/consultants')
def get_consultants():
    con = get_db()
    try:
        rows = db_rows(db_execute(con, 'SELECT * FROM consultants ORDER BY free_hours DESC, name'))
        for r in rows:
            r['projects']     = json.loads(r.get('projects') or '[]')
            r['weekly_hours'] = json.loads(r.get('weekly_hours') or '{}')
        return rows
    finally:
        con.close()

@app.get('/api/staffing-weekly')
def get_staffing_weekly():
    con = get_db()
    try:
        rows = db_rows(db_execute(con, 'SELECT * FROM staffing_weekly ORDER BY consultant_name, week_key'))
        return rows
    finally:
        con.close()

@app.post('/api/consultants')
async def sync_consultants(request: Request):
    """Pipeline: raw_team → stage_team → consultants (processed)."""
    body = await request.json()
    raw_rows = body.get('raw_rows', []) if isinstance(body, dict) else []
    filename = body.get('filename', '') if isinstance(body, dict) else ''
    if not raw_rows:
        raise HTTPException(status_code=400, detail='raw_rows required')
    con = get_db()
    try:
        if USE_PG:
            import psycopg2.extras
            cur = con.cursor()
            cur.execute('DELETE FROM raw_team')
            psycopg2.extras.execute_values(
                cur,
                'INSERT INTO raw_team (filename, row_data) VALUES %s',
                [(filename, json.dumps(r, ensure_ascii=False)) for r in raw_rows]
            )
        else:
            con.execute('DELETE FROM raw_team')
            con.executemany(
                f'INSERT INTO raw_team (filename, row_data) VALUES ({PH},{PH})',
                [(filename, json.dumps(r, ensure_ascii=False)) for r in raw_rows]
            )
        _copy_raw_to_stage(con, 'raw_team', 'stage_team')
        processed = _process_team_from_stage(con)
        _apply_staffing_to_consultants(con)
        con.commit()
        broadcast_sync('consultants_updated')
        return {'raw_saved': len(raw_rows), 'staged': len(raw_rows), 'processed': processed}
    except HTTPException:
        raise
    except Exception as e:
        import traceback; traceback.print_exc()
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        con.close()

@app.get('/api/audit')
def get_audit():
    con = get_db()
    try:
        rows = db_rows(db_execute(con, 'SELECT * FROM audit_log ORDER BY created_at DESC'))
        return rows
    finally:
        con.close()

# ── Proposals (PM workflow) ───────────────────────────────────────────────────

def _audit(con, **kw):
    db_insert(con, f"""
        INSERT INTO audit_log
          (ts, admin, admin_email, action, consultant, consultant_email,
           role, project, code, type, start_date, end_date,
           requester, requester_email, status, reject_reason)
        VALUES ({PH},{PH},{PH},{PH},{PH},{PH},{PH},{PH},{PH},{PH},{PH},{PH},{PH},{PH},{PH},{PH})
    """, (
        now_ts(), kw.get('admin',''), kw.get('admin_email',''), kw.get('action',''),
        kw.get('consultant',''), kw.get('consultant_email',''), kw.get('role',''),
        kw.get('project',''), kw.get('code',''), kw.get('type',''),
        kw.get('start_date',''), kw.get('end_date',''),
        kw.get('requester',''), kw.get('requester_email',''),
        kw.get('status',''), kw.get('reject_reason','')
    ))

def _request_summary(con, request_id):
    return db_one(db_execute(con,
        f'SELECT id, project, code, type, requester, requester_email, manager, manager_email, start_date, end_date FROM requests WHERE id={PH}',
        (request_id,)))

def _deduct_hours(con, consultant_id):
    if not consultant_id: return
    db_execute(con,
        f'UPDATE consultants SET free_hours = free_hours - weekly_capacity, assigned_hours = assigned_hours + weekly_capacity WHERE id={PH}',
        (consultant_id,))

def _restore_hours(con, consultant_id):
    if not consultant_id: return
    db_execute(con,
        f'UPDATE consultants SET free_hours = free_hours + weekly_capacity, assigned_hours = assigned_hours - weekly_capacity WHERE id={PH}',
        (consultant_id,))

@app.get('/api/proposals')
def list_proposals():
    con = get_db()
    try:
        return db_rows(db_execute(con, 'SELECT * FROM proposals ORDER BY id'))
    finally:
        con.close()

@app.post('/api/proposals', status_code=201)
async def stage_proposal(request: Request):
    """Admin stages a candidate (Staged status, no email sent yet, no hour deduction)."""
    body = await request.json()
    request_id      = int(body.get('request_id'))
    role_key        = body.get('role_key', '')
    consultant_id   = body.get('consultant_id', '')
    consultant_name = body.get('consultant_name', '')
    consultant_email= body.get('consultant_email', '')
    staged_by       = body.get('staged_by', '')
    staged_by_email = body.get('staged_by_email', '')
    if not (request_id and role_key and consultant_id):
        raise HTTPException(status_code=400, detail='request_id, role_key, consultant_id required')
    con = get_db()
    try:
        # Reject duplicate stage for same consultant on same role
        dup = db_one(db_execute(con,
            f"SELECT id FROM proposals WHERE request_id={PH} AND role_key={PH} AND consultant_id={PH} AND status NOT IN ('Rejected','PMRejected','Cancelled')",
            (request_id, role_key, consultant_id)))
        if dup:
            raise HTTPException(status_code=409, detail='Consultant already proposed for this role')
        # Next slot_index
        sl = db_one(db_execute(con,
            f"SELECT COALESCE(MAX(slot_index)+1, 0) AS si FROM proposals WHERE request_id={PH} AND role_key={PH} AND status NOT IN ('Rejected','PMRejected','Cancelled')",
            (request_id, role_key)))
        slot_idx = sl['si'] if sl else 0
        pid = db_insert(con, f"""
            INSERT INTO proposals
              (request_id, role_key, slot_index, consultant_id, consultant_name, consultant_email,
               status, staged_by, staged_by_email, staged_at)
            VALUES ({PH},{PH},{PH},{PH},{PH},{PH},'Staged',{PH},{PH},{PH})
        """, (request_id, role_key, slot_idx, consultant_id, consultant_name, consultant_email,
              staged_by, staged_by_email, now_ts()))
        con.commit()
        broadcast_sync('proposal_staged')
        return {'id': pid, 'slot_index': slot_idx, 'status': 'Staged'}
    except HTTPException:
        raise
    except Exception as e:
        import traceback; traceback.print_exc()
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        con.close()

@app.post('/api/proposals/send')
async def send_proposals(request: Request):
    """Admin sends all Staged proposals for a request to OnHold (PM email). Deducts hours per slot."""
    body = await request.json()
    request_id = int(body.get('request_id'))
    admin_name  = body.get('admin_name', '')
    admin_email = body.get('admin_email', '')
    con = get_db()
    try:
        staged = db_rows(db_execute(con,
            f"SELECT * FROM proposals WHERE request_id={PH} AND status='Staged'",
            (request_id,)))
        if not staged:
            raise HTTPException(status_code=400, detail='No staged proposals for this request')
        req = _request_summary(con, request_id)
        for p in staged:
            db_execute(con,
                f"UPDATE proposals SET status='OnHold', sent_at={PH} WHERE id={PH}",
                (now_ts(), p['id']))
            _deduct_hours(con, p['consultant_id'])
            _audit(con,
                admin=admin_name, admin_email=admin_email, action='Sent for Approval',
                consultant=p['consultant_name'], consultant_email=p['consultant_email'],
                role=p['role_key'],
                project=req['project'] if req else '', code=req['code'] if req else '',
                type=req['type'] if req else '',
                start_date=req['start_date'] if req else '', end_date=req['end_date'] if req else '',
                requester=req['requester'] if req else '', requester_email=req['requester_email'] if req else '',
                status='Awaiting Confirmation')
        con.commit()
        broadcast_sync('proposals_sent')
        return {'sent': len(staged)}
    except HTTPException:
        raise
    except Exception as e:
        import traceback; traceback.print_exc()
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        con.close()

@app.post('/api/proposals/{pid}/pm-approve')
async def pm_approve_proposal(pid: int, request: Request):
    body = await request.json()
    pm_name  = body.get('pm_name', '')
    pm_email = body.get('pm_email', '')
    comment  = body.get('comment', '')
    con = get_db()
    try:
        p = db_one(db_execute(con, f'SELECT * FROM proposals WHERE id={PH}', (pid,)))
        if not p: raise HTTPException(status_code=404, detail='Proposal not found')
        if p['status'] != 'OnHold':
            raise HTTPException(status_code=409, detail=f"Cannot PM-approve from status {p['status']}")
        db_execute(con,
            f"UPDATE proposals SET status='PMApproved', pm_decided_by={PH}, pm_decided_by_email={PH}, pm_decided_at={PH}, pm_comment={PH} WHERE id={PH}",
            (pm_name, pm_email, now_ts(), comment, pid))
        req = _request_summary(con, p['request_id'])
        _audit(con,
            admin=pm_name, admin_email=pm_email, action='PM Approved',
            consultant=p['consultant_name'], consultant_email=p['consultant_email'],
            role=p['role_key'],
            project=req['project'] if req else '', code=req['code'] if req else '',
            type=req['type'] if req else '',
            start_date=req['start_date'] if req else '', end_date=req['end_date'] if req else '',
            requester=req['requester'] if req else '', requester_email=req['requester_email'] if req else '',
            status='PM Approved')
        con.commit()
        broadcast_sync('proposal_pm_approved')
        return {'status': 'PMApproved'}
    except HTTPException:
        raise
    except Exception as e:
        import traceback; traceback.print_exc()
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        con.close()

@app.post('/api/proposals/{pid}/pm-reject')
async def pm_reject_proposal(pid: int, request: Request):
    body = await request.json()
    pm_name  = body.get('pm_name', '')
    pm_email = body.get('pm_email', '')
    reason   = body.get('reason', '').strip()
    if not reason:
        raise HTTPException(status_code=400, detail='Reason required')
    con = get_db()
    try:
        p = db_one(db_execute(con, f'SELECT * FROM proposals WHERE id={PH}', (pid,)))
        if not p: raise HTTPException(status_code=404, detail='Proposal not found')
        if p['status'] != 'OnHold':
            raise HTTPException(status_code=409, detail=f"Cannot PM-reject from status {p['status']}")
        db_execute(con,
            f"UPDATE proposals SET status='PMRejected', pm_decided_by={PH}, pm_decided_by_email={PH}, pm_decided_at={PH}, reject_reason={PH} WHERE id={PH}",
            (pm_name, pm_email, now_ts(), reason, pid))
        _restore_hours(con, p['consultant_id'])
        req = _request_summary(con, p['request_id'])
        _audit(con,
            admin=pm_name, admin_email=pm_email, action='PM Rejected',
            consultant=p['consultant_name'], consultant_email=p['consultant_email'],
            role=p['role_key'],
            project=req['project'] if req else '', code=req['code'] if req else '',
            type=req['type'] if req else '',
            start_date=req['start_date'] if req else '', end_date=req['end_date'] if req else '',
            requester=req['requester'] if req else '', requester_email=req['requester_email'] if req else '',
            status='Rejected', reject_reason=reason)
        con.commit()
        broadcast_sync('proposal_pm_rejected')
        return {'status': 'PMRejected'}
    except HTTPException:
        raise
    except Exception as e:
        import traceback; traceback.print_exc()
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        con.close()

@app.post('/api/proposals/{pid}/finalize')
async def finalize_proposal(pid: int, request: Request):
    body = await request.json()
    admin_name  = body.get('admin_name', '')
    admin_email = body.get('admin_email', '')
    con = get_db()
    try:
        p = db_one(db_execute(con, f'SELECT * FROM proposals WHERE id={PH}', (pid,)))
        if not p: raise HTTPException(status_code=404, detail='Proposal not found')
        if p['status'] != 'PMApproved':
            raise HTTPException(status_code=409, detail='Proposal must be PM-approved before finalize')
        db_execute(con,
            f"UPDATE proposals SET status='Confirmed', finalized_by={PH}, finalized_by_email={PH}, finalized_at={PH} WHERE id={PH}",
            (admin_name, admin_email, now_ts(), pid))
        # If all required slots for this request are Confirmed, mark request Fulfilled
        req = db_one(db_execute(con, f'SELECT * FROM requests WHERE id={PH}', (p['request_id'],)))
        hc  = json.loads(req.get('headcount') or '{}') if req else {}
        all_filled = True
        for role, cnt in hc.items():
            if not cnt: continue
            done = db_one(db_execute(con,
                f"SELECT COUNT(*) AS n FROM proposals WHERE request_id={PH} AND role_key={PH} AND status='Confirmed'",
                (p['request_id'], role)))
            if (done['n'] if done else 0) < cnt:
                all_filled = False
                break
        if all_filled and req:
            db_execute(con, f"UPDATE requests SET status='Fulfilled' WHERE id={PH}", (p['request_id'],))
        _audit(con,
            admin=admin_name, admin_email=admin_email, action='Finalized',
            consultant=p['consultant_name'], consultant_email=p['consultant_email'],
            role=p['role_key'],
            project=req['project'] if req else '', code=req['code'] if req else '',
            type=req['type'] if req else '',
            start_date=req['start_date'] if req else '', end_date=req['end_date'] if req else '',
            requester=req['requester'] if req else '', requester_email=req['requester_email'] if req else '',
            status='Confirmed')
        con.commit()
        broadcast_sync('proposal_finalized')
        return {'status': 'Confirmed', 'request_status': 'Fulfilled' if all_filled else (req['status'] if req else '')}
    except HTTPException:
        raise
    except Exception as e:
        import traceback; traceback.print_exc()
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        con.close()

@app.delete('/api/requests/fulfilled')
def reset_fulfilled_requests():
    """Delete all Fulfilled requests and their proposals. Hours were already locked-in
    at Confirmed time so we do NOT restore them — this is a clean wipe of completed work."""
    con = get_db()
    try:
        ids = db_rows(db_execute(con, "SELECT id FROM requests WHERE status='Fulfilled'"))
        n = len(ids)
        if n == 0:
            return {'deleted': 0}
        id_list = [r['id'] for r in ids]
        placeholders = ','.join([PH] * n)
        db_execute(con, f'DELETE FROM proposals WHERE request_id IN ({placeholders})', tuple(id_list))
        db_execute(con, f'DELETE FROM requests WHERE id IN ({placeholders})', tuple(id_list))
        con.commit()
        broadcast_sync('requests_reset')
        return {'deleted': n}
    except Exception as e:
        import traceback; traceback.print_exc()
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        con.close()

@app.delete('/api/proposals/{pid}')
def delete_proposal(pid: int):
    """Unstage a Staged proposal or cancel a higher-status one. Restores hours if any were deducted."""
    con = get_db()
    try:
        p = db_one(db_execute(con, f'SELECT * FROM proposals WHERE id={PH}', (pid,)))
        if not p: raise HTTPException(status_code=404, detail='Proposal not found')
        if p['status'] in ('OnHold','PMApproved','Confirmed'):
            _restore_hours(con, p['consultant_id'])
        db_execute(con, f'DELETE FROM proposals WHERE id={PH}', (pid,))
        con.commit()
        broadcast_sync('proposal_deleted')
        return {'deleted': True}
    except HTTPException:
        raise
    except Exception as e:
        import traceback; traceback.print_exc()
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        con.close()

# ── DB Browser ────────────────────────────────────────────────────────────────

_DB_BROWSER_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>StaffingOps · DB Browser</title>
<style>
  *{box-sizing:border-box;margin:0;padding:0}
  body{font-family:'Segoe UI',sans-serif;background:#0f1117;color:#e2e8f0;display:flex;height:100vh;overflow:hidden}
  #sidebar{width:200px;min-width:200px;background:#1a1d27;border-right:1px solid #2d3148;display:flex;flex-direction:column;padding:16px 0}
  #sidebar h3{padding:0 16px 12px;font-size:11px;text-transform:uppercase;letter-spacing:.08em;color:#7c85a2}
  .tbl-btn{padding:8px 16px;cursor:pointer;font-size:13px;color:#b0bec5;border:none;background:none;text-align:left;width:100%;transition:background .15s}
  .tbl-btn:hover,.tbl-btn.active{background:#2a2f45;color:#e2e8f0}
  #right{flex:1;display:flex;flex-direction:column;overflow:hidden}
  #qbar{padding:12px 16px;border-bottom:1px solid #2d3148;display:flex;gap:8px;background:#13161f}
  #sql{flex:1;background:#1a1d27;border:1px solid #2d3148;color:#e2e8f0;padding:8px 10px;font-family:monospace;font-size:13px;border-radius:6px;resize:none;height:60px}
  #sql:focus{outline:none;border-color:#4f6ef7}
  #run{background:#4f6ef7;color:#fff;border:none;border-radius:6px;padding:8px 20px;cursor:pointer;font-size:13px;white-space:nowrap;align-self:flex-end}
  #run:hover{background:#3d5ce5}
  #meta{padding:6px 16px;font-size:12px;color:#7c85a2;background:#0f1117;border-bottom:1px solid #1e2235}
  #results{flex:1;overflow:auto;padding:0}
  table{width:100%;border-collapse:collapse;font-size:13px}
  th{background:#1a1d27;padding:8px 12px;text-align:left;font-weight:600;color:#94a3b8;font-size:11px;text-transform:uppercase;letter-spacing:.05em;border-bottom:1px solid #2d3148;position:sticky;top:0}
  td{padding:7px 12px;border-bottom:1px solid #1a1e2e;color:#cbd5e1;max-width:300px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
  tr:hover td{background:#161927}
  .err{padding:16px;color:#f87171;font-family:monospace;font-size:13px}
  .empty{padding:24px;color:#4a5280;text-align:center;font-size:13px}
  #login{display:flex;align-items:center;justify-content:center;height:100vh;background:#0f1117;flex-direction:column;gap:16px}
  #login h2{color:#e2e8f0;font-size:20px}
  #login input{background:#1a1d27;border:1px solid #2d3148;color:#e2e8f0;padding:10px 14px;border-radius:6px;font-size:14px;width:260px}
  #login input:focus{outline:none;border-color:#4f6ef7}
  #login button{background:#4f6ef7;color:#fff;border:none;border-radius:6px;padding:10px 24px;cursor:pointer;font-size:14px;width:260px}
  #login .err{padding:0;text-align:center}
</style>
</head>
<body>
<div id="login" style="display:none">
  <h2>DB Browser</h2>
  <input id="pw" type="password" placeholder="Password" onkeydown="if(event.key==='Enter')doLogin()">
  <button onclick="doLogin()">Enter</button>
  <div class="err" id="lerr"></div>
</div>
<div id="app" style="display:none">
  <div id="sidebar">
    <h3>Tables</h3>
    <button class="tbl-btn" onclick="loadTable('requests')">requests</button>
    <button class="tbl-btn" onclick="loadTable('consultants')">consultants</button>
    <button class="tbl-btn" onclick="loadTable('audit_log')">audit_log</button>
    <button class="tbl-btn" onclick="loadTable('staffing')">staffing</button>
    <button class="tbl-btn" onclick="loadTable('staffing_weekly')">staffing_weekly</button>
    <button class="tbl-btn" onclick="loadTable('proposals')">proposals</button>
    <button class="tbl-btn" onclick="loadTable('raw_team')">raw_team</button>
    <button class="tbl-btn" onclick="loadTable('raw_staffing_csv')">raw_staffing_csv</button>
    <button class="tbl-btn" onclick="loadTable('stage_team')">stage_team</button>
    <button class="tbl-btn" onclick="loadTable('stage_staffing')">stage_staffing</button>
    <button class="tbl-btn" onclick="loadTable('schema_version')">schema_version</button>
  </div>
  <div id="right">
    <div id="qbar">
      <textarea id="sql" placeholder="SELECT * FROM requests LIMIT 50"></textarea>
      <button id="run" onclick="runQuery()">Run ▶</button>
    </div>
    <div id="meta"></div>
    <div id="results"><div class="empty">Pick a table or write a query</div></div>
  </div>
</div>
<script>
const KEY_STORE = 'dbkey';
let key = sessionStorage.getItem(KEY_STORE) || '';

function init() {
  if (key) { document.getElementById('app').style.display='flex'; }
  else { document.getElementById('login').style.display='flex'; }
}

function doLogin() {
  key = document.getElementById('pw').value.trim();
  fetch('/api/db/query?key=' + encodeURIComponent(key), {
    method:'POST', headers:{'Content-Type':'application/json'},
    body: JSON.stringify({sql:'SELECT 1'})
  }).then(r => {
    if (r.status === 403) { document.getElementById('lerr').textContent='Wrong password'; key=''; return; }
    sessionStorage.setItem(KEY_STORE, key);
    document.getElementById('login').style.display='none';
    document.getElementById('app').style.display='flex';
  });
}

function loadTable(name) {
  document.querySelectorAll('.tbl-btn').forEach(b => b.classList.remove('active'));
  event.target.classList.add('active');
  document.getElementById('sql').value = 'SELECT * FROM ' + name + ' LIMIT 100';
  runQuery();
}

async function runQuery() {
  const sql = document.getElementById('sql').value.trim();
  if (!sql) return;
  document.getElementById('meta').textContent = 'Running…';
  document.getElementById('results').innerHTML = '';
  const t0 = Date.now();
  const res = await fetch('/api/db/query?key=' + encodeURIComponent(key), {
    method:'POST', headers:{'Content-Type':'application/json'},
    body: JSON.stringify({sql})
  });
  const data = await res.json();
  const ms = Date.now() - t0;
  if (!res.ok) {
    document.getElementById('meta').textContent = '';
    document.getElementById('results').innerHTML = '<div class="err">' + (data.detail || data.error || 'Error') + '</div>';
    return;
  }
  const {columns, rows} = data;
  document.getElementById('meta').textContent = rows.length + ' row' + (rows.length!==1?'s':'') + ' · ' + ms + 'ms';
  if (!rows.length) { document.getElementById('results').innerHTML = '<div class="empty">No rows returned</div>'; return; }
  let h = '<table><thead><tr>' + columns.map(c=>'<th>'+c+'</th>').join('') + '</tr></thead><tbody>';
  rows.forEach(r => {
    h += '<tr>' + columns.map(c => {
      let v = r[c];
      if (v === null || v === undefined) v = '<span style="color:#4a5280">NULL</span>';
      else { v = String(v); if (v.length > 120) v = v.slice(0,120)+'…'; v = v.replace(/</g,'&lt;'); }
      return '<td title="'+String(r[c]||'').replace(/"/g,'&quot;')+'">'+v+'</td>';
    }).join('') + '</tr>';
  });
  h += '</tbody></table>';
  document.getElementById('results').innerHTML = h;
}

init();
</script>
</body></html>"""

@app.get('/db', response_class=HTMLResponse)
def db_browser():
    return HTMLResponse(_DB_BROWSER_HTML)

@app.post('/api/db/query')
def db_query(request: Request, body: dict):
    key = request.query_params.get('key', '')
    if not DB_BROWSER_KEY or key != DB_BROWSER_KEY:
        raise HTTPException(status_code=403, detail='Forbidden')
    sql = (body.get('sql') or '').strip()
    if not sql:
        raise HTTPException(status_code=400, detail='No SQL provided')
    con = get_db()
    try:
        cur = db_execute(con, sql)
        is_select = sql.upper().lstrip().startswith(('SELECT', 'WITH', 'EXPLAIN'))
        if is_select:
            rows = db_rows(cur)
            columns = list(rows[0].keys()) if rows else (
                [d[0] for d in cur.description] if cur.description else []
            )
            return {'columns': columns, 'rows': rows}
        else:
            rowcount = cur.rowcount if hasattr(cur, 'rowcount') else -1
            con.commit()
            return {'columns': ['affected_rows'], 'rows': [{'affected_rows': rowcount}]}
    except Exception as e:
        try: con.rollback()
        except Exception: pass
        raise HTTPException(status_code=400, detail=str(e))
    finally:
        con.close()

# ── Local dev entry point ──────────────────────────────────────────────────────

if __name__ == '__main__':
    import uvicorn
    port = int(os.environ.get('PORT', 8000))
    print(f'StaffingOps v3 running at http://localhost:{port}')
    uvicorn.run(app, host='0.0.0.0', port=port)
