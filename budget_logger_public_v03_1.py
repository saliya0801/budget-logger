#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""budget_logger_public_v03_1.py - single-file budget tension dashboard (stdlib only).

v03.1 review pass 3 closes three data-integrity gaps:
- Storage uncertainty never discards saved data: on any storage error the
  in-memory snapshot is resynchronized from disk before the request fails
  (5xx), so a landed-but-unconfirmed row is kept, not quarantined away.
- Retention caps are true caps: pruning accounts for the incoming row, so
  row count and file size stay within bounds after every append.
- reset_at timestamps are canonicalized to UTC before comparison, so the
  same instant written as +08:00 is not misread as a new budget cycle.

v03 data-integrity hardening (review pass 2):
- One transaction boundary: shape validation, ordering check, period and
  episode decision, quota/prune, torn-tail repair, append, fsync and
  read-back all happen under a single lock. A request is answered 2xx only
  after the row is confirmed readable from disk.
- Torn/partial tail lines are isolated to curve_torn_evidence.log before the
  next append; evidence is preserved, the curve is repaired.
- Episode (need_id) is derived from the committed durable row: it only
  advances on a successful overdue -> ok transition, and survives restarts.
- Live writers cannot claim source=demo; demo rows are display-only, and the
  demo-only card carries a null meter (no synthetic values as observed data).
- JSON edges: duplicate keys rejected, NaN/Infinity rejected, booleans
  rejected, huge integers rejected cleanly (no crash, no connection reset).
- Timezone policy: naive timestamps are read as UTC; date-only strings are
  rejected; timestamps more than 300 s in the future are rejected.
- Atomic writes: pruning and config use temp file + os.replace.
- Owner login for browsers: GET/POST /login sets an HttpOnly SameSite=Strict
  session cookie (no tokens in URLs, ever). Header token auth still works.
- Retention bounded by both row count and file size; ordinary appends avoid
  full-disk scans (in-memory snapshot, single process, single replica).

Requires Python 3.12+. Bring your own samples: POST /sample.
Usage: python budget_logger_public_v03_1.py [port] [data_dir]
Env: PORT, DATA_DIR, BIND (default 127.0.0.1), BUDGET_TOKEN, COOKIE_SECURE.
"""
import json, math, os, sys, hmac, secrets, datetime, threading, urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DEFAULT_PORT = 8787
INTERVAL_SEC = 600
KEEP = 500            # /curve.jsonl returns the last 500 samples (contract)
MAX_BODY = 4096        # request body cap in bytes
MAX_CONCURRENT = 16    # in-flight authorized handler work
MAX_ROWS = 100000      # retention cap (rows)
MAX_FILE_BYTES = 33554432  # retention cap (bytes, 32 MiB)
FUTURE_SKEW_SEC = 300  # reject timestamps more than this far in the future
SESSION_TTL_SEC = 43200
ALLOWED_KEYS = {"ts", "usage_percentage", "initial_budget", "currency", "reset_at", "source"}

def now_utc():
    return datetime.datetime.now(datetime.timezone.utc)

def parse_ts(ts):
    if not isinstance(ts, str) or not ts:
        return None
    try:
        dt = datetime.datetime.fromisoformat(ts)
    except Exception:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.timezone.utc)
    try:
        return dt.astimezone(datetime.timezone.utc)
    except (OverflowError, ValueError):
        return None

def is_num(x):
    if isinstance(x, bool) or not isinstance(x, (int, float)):
        return False
    try:
        return math.isfinite(float(x))
    except (OverflowError, ValueError):
        return False

def _reject_const(s):
    raise ValueError("non-finite constant rejected: " + s)

def _pairs_hook(pairs):
    d = {}
    for k, v in pairs:
        if k in d:
            raise ValueError("duplicate key rejected: " + str(k))
        d[k] = v
    return d

def strict_json_loads(text):
    return json.loads(text, parse_constant=_reject_const, object_pairs_hook=_pairs_hook)

def serialize_row(rec):
    return (json.dumps(rec) + "\n").encode("utf-8")

class Store:
    """Single-process, single-replica append-only curve store.

    All mutations go through commit(), which holds one lock for the whole
    transaction. Reads take a short lock to snapshot in-memory state.
    """

    def __init__(self, data_dir):
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self.curve_path = os.path.join(data_dir, "curve.jsonl")
        self.cfg_path = os.path.join(data_dir, "config.json")
        self.evidence_path = os.path.join(data_dir, "curve_torn_evidence.log")
        self.lock = threading.RLock()
        self.cfg = {"interval_sec": INTERVAL_SEC}
        if os.path.exists(self.cfg_path):
            try:
                with open(self.cfg_path, encoding="utf-8") as f:
                    loaded = json.load(f)
                if isinstance(loaded, dict):
                    self.cfg.update({k: v for k, v in loaded.items()
                                     if k == "interval_sec"})
            except Exception:
                pass
        if not is_num(self.cfg.get("interval_sec")) or self.cfg["interval_sec"] <= 0:
            self.cfg["interval_sec"] = INTERVAL_SEC
        self.save_cfg()
        self._rows = []       # last verified in-memory snapshot (demo + real)
        self._storage_unhealthy = False
        self._load_rows()
        if not os.path.exists(self.curve_path):
            self.seed_demo()

    # ---------- config ----------

    def save_cfg(self):
        tmp = self.cfg_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.cfg, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.cfg_path)

    # ---------- load / seed ----------

    def _load_rows(self):
        try:
            with open(self.curve_path, "rb") as f:
                raw = f.read(MAX_FILE_BYTES + 65536)
        except FileNotFoundError:
            return
        for line in raw.split(b"\n"):
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line.decode("utf-8"))
                if isinstance(r, dict):
                    self._rows.append(r)
            except Exception:
                break  # append-only: anything from here on is a torn tail

    def _resync_from_disk_locked(self):
        """Replace the snapshot only after a readable recovery; otherwise fence writes."""
        old = self._rows
        self._storage_unhealthy = True
        try:
            if not os.path.isfile(self.curve_path):
                raise OSError("curve file unavailable")
            self._rows = []
            self._load_rows()
            if old and not self._rows:
                raise OSError("no recoverable rows")
        except Exception:
            self._rows = old
            return False
        self._storage_unhealthy = False
        return True

    def seed_demo(self):
        rows = []
        now = now_utc()
        pct = 1.2
        for i in range(47, -1, -1):
            ts = (now - datetime.timedelta(minutes=30 * i)).isoformat()
            pct = round(pct + 0.07 + (0.02 * ((i * 37) % 5 - 2)), 4)
            rows.append({"ts": ts, "usage_percentage": pct, "initial_budget": 100,
                         "currency": "USD", "period": 0, "period_reason": None,
                         "episode": 0,
                         "reset_at": (now + datetime.timedelta(days=30)).isoformat(),
                         "err": None, "source": "demo"})
        with open(self.curve_path, "wb") as f:
            for r in rows:
                f.write(serialize_row(r))
            f.flush()
            os.fsync(f.fileno())
        self._rows = rows

    # ---------- reads ----------

    def rows(self, n=KEEP):
        with self.lock:
            return list(self._rows[-n:])

    def real_rows(self):
        return [r for r in self.rows(MAX_ROWS) if r.get("source") != "demo"]

    # ---------- transaction ----------

    def commit(self, payload):
        """One transaction: validate -> decide -> append -> read back.

        Returns (rec, None) on success, (None, errmsg) on rejection.
        """
        err = _check_shape(payload)
        if err:
            return None, err
        pct = float(payload["usage_percentage"])
        ts_dt = payload.get("_ts_dt")
        src = payload.get("source") or "manual"
        with self.lock:
            if self._storage_unhealthy and not self._resync_from_disk_locked():
                return None, "storage"
            real = [r for r in self._rows if r.get("source") != "demo"]
            prev = real[-1] if real else None
            if prev is not None:
                prev_ts = parse_ts(prev.get("ts"))
                if prev_ts and ts_dt <= prev_ts:
                    return None, "out-of-order sample (ts must be newer than the last real sample)"
            # period / reset lineage
            period = int(prev.get("period", 0)) if prev else 0
            period_reason = None
            ra = payload.get("reset_at", None)
            if ra is None and prev is not None:
                ra = prev.get("reset_at")  # carry the known reset lineage forward
            if ra is not None:
                ra_dt = parse_ts(ra)
                if ra_dt is None:
                    return None, "reset_at must be an ISO 8601 datetime"
                ra = ra_dt.astimezone(datetime.timezone.utc).isoformat()
            if prev is not None:
                prev_reset = prev.get("reset_at")
                prev_pct = prev.get("usage_percentage")
                reset_changed = (ra is not None and prev_reset is not None
                                  and parse_ts(prev_reset) != parse_ts(ra))
                if reset_changed:
                    period += 1
                    period_reason = "reset_at_change"
                elif is_num(prev_pct) and pct < float(prev_pct) * 0.5:
                    period += 1
                    period_reason = "usage_drop"
            # episode: only a committed overdue -> ok transition advances it
            interval = float(self.cfg.get("interval_sec", INTERVAL_SEC))
            if prev is not None:
                prev_last = parse_ts(prev.get("ts"))
                prev_overdue = prev_last is not None and (now_utc() - (prev_last + datetime.timedelta(seconds=interval))).total_seconds() > 0.0
            else:
                prev_overdue = False
            new_overdue = (now_utc() - (ts_dt + datetime.timedelta(seconds=interval))).total_seconds() > 0.0
            base_ep = int(prev.get("episode", 0)) if prev else 0
            episode = base_ep + 1 if (prev_overdue and not new_overdue) else base_ep
            rec = {
                "ts": ts_dt.isoformat(),
                "usage_percentage": pct,
                "initial_budget": (float(payload["initial_budget"])
                                   if is_num(payload.get("initial_budget")) else None),
                "currency": payload.get("currency"),
                "period": period,
                "period_reason": period_reason,
                "episode": episode,
                "reset_at": ra,
                "err": None,
                "source": src}
            line = serialize_row(rec)
            try:
                self._repair_tail_locked()
                self._prune_locked(len(line))
                self._append_locked(rec, line)
            except OSError:
                # storage outcome uncertain: resync memory from disk so a
                # landed-but-unconfirmed row is never discarded later
                self._resync_from_disk_locked()
                return None, "storage"
            self._rows.append(rec)
            return rec, None

    # ---------- internals (lock held) ----------

    def _repair_tail_locked(self):
        """Ensure the file tail is exactly the serialization of memory.

        Anything after the valid prefix is preserved in the evidence log.
        """
        # fast path: last line matches the last memory row -> tail is clean
        if self._rows:
            line = serialize_row(self._rows[-1])
            try:
                with open(self.curve_path, "rb") as f:
                    f.seek(-len(line), 2)
                    if f.read() == line:
                        return
            except OSError:
                pass
        elif os.path.exists(self.curve_path) and os.path.getsize(self.curve_path) == 0:
            return
        # slow path (rare): full rebuild from the authoritative memory snapshot
        expected = b"".join(serialize_row(r) for r in self._rows)
        try:
            with open(self.curve_path, "rb") as f:
                raw = f.read()
        except FileNotFoundError:
            raw = b""
        if raw == expected:
            return
        common = 0
        limit = min(len(raw), len(expected))
        while common < limit and raw[common] == expected[common]:
            common += 1
        discarded = raw[common:]
        if discarded:
            with open(self.evidence_path, "ab") as f:
                f.write(("---- torn tail quarantined " + now_utc().isoformat() + " ----\n").encode("utf-8"))
                f.write(discarded)
                if not discarded.endswith(b"\n"):
                    f.write(b"\n")
                f.flush()
                os.fsync(f.fileno())
        tmp = self.curve_path + ".tmp"
        with open(tmp, "wb") as f:
            f.write(expected)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.curve_path)

    def _prune_locked(self, incoming_size):
        """True caps: after the incoming append, rows and bytes stay in bounds.

        Prunes BEFORE the append, accounting for the incoming row, so the
        caps can never be exceeded by the act of appending itself.
        """
        while True:
            try:
                file_size = os.path.getsize(self.curve_path)
            except OSError:
                file_size = 0
            if len(self._rows) + 1 <= MAX_ROWS and file_size + incoming_size <= MAX_FILE_BYTES:
                return
            if not self._rows:
                # empty store and still over: only possible when the incoming
                # row alone exceeds the byte cap (cannot happen with MAX_BODY,
                # but the cap is enforced anyway)
                raise OSError("incoming row exceeds storage cap")
            keep_n = len(self._rows) // 2
            if keep_n + 1 > MAX_ROWS:
                keep_n = max(0, MAX_ROWS - 1)
            keep = self._rows[-keep_n:] if keep_n else []
            expected = b"".join(serialize_row(r) for r in keep)
            tmp = self.curve_path + ".tmp"
            with open(tmp, "wb") as f:
                f.write(expected)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self.curve_path)
            self._rows = keep

    def _append_locked(self, rec, line):
        with open(self.curve_path, "ab") as f:
            f.write(line)
            f.flush()
            os.fsync(f.fileno())
        # read back: only a readable, matching last line counts as landed
        with open(self.curve_path, "rb") as f:
            f.seek(-len(line), 2)
            back = f.read()
        if back != line:
            raise OSError("append read-back mismatch")

def _check_shape(payload):
    """Pure shape validation, no store access. Returns errmsg or None."""
    if not isinstance(payload, dict):
        return "json object required"
    extra = set(payload.keys()) - ALLOWED_KEYS
    if extra:
        return "unknown keys: " + ",".join(sorted(extra))
    pct = payload.get("usage_percentage")
    if not is_num(pct):
        return "usage_percentage must be a finite number"
    if float(pct) < 0 or float(pct) > 1000000:
        return "usage_percentage out of range"
    ts = payload.get("ts", None)
    if ts is None:
        payload["_ts_dt"] = now_utc()
    else:
        if not isinstance(ts, str) or ("T" not in ts and " " not in ts):
            return "ts must be an ISO 8601 datetime (with time)"
        ts_dt = parse_ts(ts)
        if ts_dt is None:
            return "ts must be an ISO 8601 datetime"
        if (ts_dt - now_utc()).total_seconds() > FUTURE_SKEW_SEC:
            return "ts too far in the future"
        payload["_ts_dt"] = ts_dt
    ib = payload.get("initial_budget", None)
    if ib is not None and not is_num(ib):
        return "initial_budget must be a finite number"
    cur = payload.get("currency", None)
    if cur is not None and (not isinstance(cur, str) or not cur or len(cur) > 8):
        return "currency must be a 1-8 char string"
    ra = payload.get("reset_at", None)
    if ra is not None:
        if not isinstance(ra, str) or ("T" not in ra and " " not in ra):
            return "reset_at must be an ISO 8601 datetime"
        if parse_ts(ra) is None:
            return "reset_at must be an ISO 8601 datetime"
    src = payload.get("source", None)
    if src is not None:
        if not isinstance(src, str) or not src or len(src) > 32:
            return "source must be a 1-32 char string"
        if src == "demo":
            return "source 'demo' is reserved"
    return None

# ---------- cards ----------

def pct_delta_points(rows):
    """Same-period percentage-point change since the newest sample >= 1 h old."""
    if not rows:
        return None, None
    latest = rows[-1]
    lt = parse_ts(latest.get("ts"))
    if not lt:
        return None, None
    per = latest.get("period", 0)
    for r in rows[-2::-1]:
        if r.get("period", 0) != per:
            break
        rt = parse_ts(r.get("ts"))
        if rt and (lt - rt).total_seconds() >= 3600:
            a = r.get("usage_percentage")
            b = latest.get("usage_percentage")
            if not is_num(a) or not is_num(b):
                return None, None
            return round(float(b) - float(a), 4), round((lt - rt).total_seconds(), 0)
    return None, None

def build_cards(store):
    interval = float(store.cfg.get("interval_sec", INTERVAL_SEC))
    snap = store.rows(MAX_ROWS)
    real = [r for r in snap if r.get("source") != "demo" and r.get("err") is None]
    demo_only = not real
    base = real
    if demo_only:
        base = [r for r in snap if r.get("err") is None]  # chart illustration only
    last = real[-1] if real else None
    now = now_utc()
    last_done = parse_ts(last["ts"]) if last else None
    next_due = (last_done + datetime.timedelta(seconds=interval)) if last_done else None
    overdue_raw = (now - next_due).total_seconds() if next_due else 0.0
    overdue = overdue_raw > 0.0
    overdue_min = round(max(0.0, overdue_raw) / 60.0, 1)
    if demo_only:
        status = "no_data"
    elif overdue:
        status = "overdue"
    else:
        status = "ok"
    episode = int(last.get("episode", 0)) if last else 0
    need_id = "budget-need-%d" % episode
    meter = None
    if last is not None:
        d_pts, d_age = pct_delta_points(real)
        meter = {"usage_percentage": last.get("usage_percentage"),
                 "initial_budget": last.get("initial_budget"),
                 "currency": last.get("currency"),
                 "reset_at": last.get("reset_at"),
                 "period": last.get("period"),
                 "pct_delta_points": d_pts,
                 "pct_delta_anchor_age_sec": d_age}
    card = {
        "schema": "budget_need_card_v03",
        "need_id": need_id,
        "ts": now.isoformat(),
        "who": "budget-curve",
        "status": status,
        "need": "keep the curve fresh; surface usage pace",
        "resource": "POST /sample from your own script or webhook",
        "tension": {
            "last_done": last_done.isoformat() if last_done else None,
            "interval_sec": interval,
            "next_due": next_due.isoformat() if next_due else None,
            "overdue_min": overdue_min},
        "meter": meter,
        "next_step": ("POST /sample with a fresh value" if status == "overdue"
                      else ("POST a first real sample" if status == "no_data" else "")),
        "decision_owner": "you",
        "report": status == "overdue"}
    return {"cards": [card], "rows": base, "demo_only": demo_only}

# ---------- page ----------

def sparkline_svg(rows, w=600, h=140, n=48):
    pts = [r for r in rows if is_num(r.get("usage_percentage"))][-n:]
    if len(pts) < 2:
        return "<div>not enough samples yet</div>"
    vals = [p["usage_percentage"] for p in pts]
    lo = min(vals)
    hi = max(vals)
    span = (hi - lo) or 1.0
    step = w / float(len(vals) - 1)
    coords = []
    for i, v in enumerate(vals):
        x = round(i * step, 1)
        y = round(h - 8 - ((v - lo) / span) * (h - 24), 1)
        coords.append(str(x) + "," + str(y))
    parts = []
    parts.append('<svg viewBox="0 0 %d %d" xmlns="http://www.w3.org/2000/svg">' % (w, h))
    parts.append('<polyline fill="none" stroke="#4a7" stroke-width="2" points="')
    parts.append(" ".join(coords))
    parts.append('"/></svg>')
    return "".join(parts)

PAGE_TMPL = """<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>Budget Tension</title>
<style>
body{font-family:system-ui;max-width:720px;margin:32px auto;padding:0 16px;color:#222}
table{border-collapse:collapse;margin:12px 0}td,th{border:1px solid #ccc;padding:4px 10px;text-align:left}
.ok{color:#2a7}.overdue{color:#c33;font-weight:600}.no_data{color:#888}
svg{width:100%;height:auto}.demo{background:#fff3cd;border:1px solid #e0c96a;padding:6px 10px;border-radius:6px}
form{margin:16px 0}input{padding:6px;margin-right:8px}
</style></head><body>
<h1>Budget Tension</h1>
__DEMO__
<p>Single-file, zero-dependency. Feed samples via <code>POST /sample</code> (token) or use the <a href="/login">owner login</a>.</p>
<h2>Meter</h2>
<p>usage: <b>__PCT__</b> &middot; pace: __PACE__</p>
<h2>Tension</h2>
<table><tr><th>status</th><th>last_done</th><th>interval_s</th><th>next_due</th><th>overdue_min</th></tr>
<tr class="__STATUS__"><td>__STATUS__</td><td>__LASTDONE__</td><td>__INTERVAL__</td><td>__NEXTDUE__</td><td>__OVERDUE__</td></tr></table>
__SPARK__
<p>endpoints: <code>POST /sample</code> <code>GET /cards.json</code> <code>GET /curve.jsonl</code> <code>GET /healthz</code> <code>POST /logout</code></p>
</body></html>
"""

LOGIN_TMPL = """<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>Budget Tension - login</title>
<style>body{font-family:system-ui;max-width:480px;margin:48px auto;padding:0 16px;color:#222}
input{padding:6px;width:60%}button{padding:6px 14px}</style></head><body>
<h1>Owner login</h1>
<p>Enter the owner token (BUDGET_TOKEN). It is sent once and stored as an
HttpOnly session cookie; tokens are never accepted in URLs.</p>
<form method="post" action="/login" autocomplete="off">
<input type="password" name="token" placeholder="owner token" autofocus>
<button type="submit">sign in</button>
</form>
<p>__MSG__</p>
</body></html>
"""

def render_page(bc):
    card = bc["cards"][0]
    m = card.get("meter") or {}
    pct = m.get("usage_percentage")
    pct_txt = ("%.4f%%" % pct) if is_num(pct) else "no data"
    d_pts = m.get("pct_delta_points")
    if is_num(d_pts):
        age = m.get("pct_delta_anchor_age_sec")
        age_txt = (" over %.0f s" % age) if is_num(age) else ""
        pace_txt = "%+.4f pts%s" % (d_pts, age_txt)
    else:
        pace_txt = "n/a"
    demo = ('<p class="demo">demo data only (synthetic illustration) - POST a first real sample to start your curve</p>'
            if bc.get("demo_only") else "")
    t = card["tension"]
    return (PAGE_TMPL
            .replace("__DEMO__", demo)
            .replace("__PCT__", pct_txt)
            .replace("__PACE__", pace_txt)
            .replace("__STATUS__", card["status"])
            .replace("__LASTDONE__", str(t["last_done"]))
            .replace("__INTERVAL__", str(t["interval_sec"]))
            .replace("__NEXTDUE__", str(t["next_due"]))
            .replace("__OVERDUE__", str(t["overdue_min"]))
            .replace("__SPARK__", sparkline_svg(bc["rows"])))

def render_login(msg=""):
    return LOGIN_TMPL.replace("__MSG__", msg)

# ---------- http ----------

def make_handler(store, token):
    gate = threading.Semaphore(MAX_CONCURRENT)
    sessions = {}
    sess_lock = threading.Lock()

    def session_ok(cookie_header):
        if not cookie_header:
            return False
        for part in cookie_header.split(";"):
            k, _, v = part.strip().partition("=")
            if k == "sid" and v:
                with sess_lock:
                    exp = sessions.get(v)
                    if exp is not None and exp > now_utc():
                        return True
                    if exp is not None:
                        del sessions[v]
        return False

    class Handler(BaseHTTPRequestHandler):
        timeout = 10

        def _send(self, code, body, ctype, extra_headers=None):
            data = body.encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            for k, v in (extra_headers or []):
                self.send_header(k, v)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(data)

        def _authed(self):
            if token is None:
                return True  # loopback local trial mode
            if self.headers.get("X-Budget-Token"):
                return hmac.compare_digest(self.headers.get("X-Budget-Token", "").encode("utf-8"), token.encode("utf-8"))
            auth = self.headers.get("Authorization") or ""
            if auth.startswith("Bearer "):
                return hmac.compare_digest(auth[7:].encode("utf-8"), token.encode("utf-8"))
            return session_ok(self.headers.get("Cookie"))

        def _enter(self):
            if not gate.acquire(blocking=False):
                self._send(503, "busy", "text/plain")
                return False
            return True

        def do_GET(self):
            try:
                self._do_get()
            except Exception:
                try:
                    self._send(500, '{"error":"internal"}', "application/json")
                except Exception:
                    pass

        def _do_get(self):
            if self.path == "/healthz":
                self._send(200, '{"ok":true}', "application/json")
                return
            if self.path == "/login":
                self._send(200, render_login(), "text/html; charset=utf-8")
                return
            if not self._authed():
                self._send(401, "unauthorized", "text/plain")
                return
            if not self._enter():
                return
            try:
                if self.path == "/" or self.path.startswith("/?"):
                    self._send(200, render_page(build_cards(store)), "text/html; charset=utf-8")
                elif self.path == "/cards.json":
                    self._send(200, json.dumps(build_cards(store)["cards"], ensure_ascii=False, indent=1), "application/json")
                elif self.path == "/curve.jsonl":
                    rows = store.rows()
                    body = "".join(json.dumps(r) + "\n" for r in rows)
                    self._send(200, body, "application/jsonl")
                else:
                    self._send(404, "not found", "text/plain")
            finally:
                gate.release()

        def do_POST(self):
            try:
                self._do_post()
            except Exception:
                try:
                    self._send(500, '{"error":"internal"}', "application/json")
                except Exception:
                    pass

        def _do_post(self):
            if self.path == "/login":
                self._handle_login()
                return
            if self.path == "/logout":
                self._handle_logout()
                return
            if self.path != "/sample":
                self._send(404, "not found", "text/plain")
                return
            if not self._authed():
                self._send(401, "unauthorized", "text/plain")
                return
            try:
                ln = int(self.headers.get("Content-Length") or 0)
            except Exception:
                ln = 0
            if ln <= 0 or ln > MAX_BODY:
                self._send((413 if ln > MAX_BODY else 400), "bad content length", "text/plain")
                return
            if not self._enter():
                return
            try:
                raw = self.rfile.read(ln)
                try:
                    payload = strict_json_loads(raw.decode("utf-8"))
                except Exception:
                    self._send(400, "bad json", "text/plain")
                    return
                rec, err = store.commit(payload)
                if err:
                    if err == "storage":
                        self._send(500, '{"error":"storage"}', "application/json")
                    else:
                        self._send(400, err, "text/plain")
                    return
                self._send(200, json.dumps(build_cards(store)["cards"][0], ensure_ascii=False), "application/json")
            finally:
                gate.release()

        def _handle_login(self):
            if token is None:
                self._send(200, render_login("local trial mode: no token needed on loopback"), "text/html; charset=utf-8")
                return
            try:
                ln = int(self.headers.get("Content-Length") or 0)
            except Exception:
                ln = 0
            if ln <= 0 or ln > MAX_BODY:
                self._send(400, "bad content length", "text/plain")
                return
            body = self.rfile.read(ln).decode("utf-8", "replace")
            supplied = ""
            ctype = (self.headers.get("Content-Type") or "").lower()
            if "application/json" in ctype:
                try:
                    j = strict_json_loads(body)
                    if isinstance(j, dict) and isinstance(j.get("token"), str):
                        supplied = j["token"]
                except Exception:
                    supplied = ""
            else:
                supplied = (urllib.parse.parse_qs(body, keep_blank_values=True).get("token") or [""])[0]
            if not supplied or not hmac.compare_digest(supplied.encode("utf-8"), token.encode("utf-8")):
                self._send(401, render_login("wrong token"), "text/html; charset=utf-8")
                return
            sid = secrets.token_hex(32)
            with sess_lock:
                # opportunistic cleanup
                for k in [k for k, v in sessions.items() if v <= now_utc()]:
                    del sessions[k]
                sessions[sid] = now_utc() + datetime.timedelta(seconds=SESSION_TTL_SEC)
            cookie = "sid=%s; HttpOnly; SameSite=Strict; Path=/; Max-Age=%d" % (sid, SESSION_TTL_SEC)
            if os.environ.get("COOKIE_SECURE") == "1":
                cookie += "; Secure"
            self._send(303, "", "text/plain", [("Set-Cookie", cookie), ("Location", "/")])

        def _handle_logout(self):
            cookie_header = self.headers.get("Cookie") or ""
            for part in cookie_header.split(";"):
                k, _, v = part.strip().partition("=")
                if k == "sid" and v:
                    with sess_lock:
                        sessions.pop(v, None)
            self._send(303, "", "text/plain",
                       [("Set-Cookie", "sid=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0"), ("Location", "/login")])

        def log_message(self, fmt, *args):
            pass  # never log headers, tokens or cookies

    return Handler

def main():
    if sys.version_info < (3, 12):
        print("WARN: Python 3.12+ recommended (ISO-8601 parsing stability); running " + sys.version.split()[0])
    port = int(sys.argv[1]) if len(sys.argv) > 1 else int(os.environ.get("PORT") or DEFAULT_PORT)
    data_dir = sys.argv[2] if len(sys.argv) > 2 else (os.environ.get("DATA_DIR") or "budget_public_data")
    bind = os.environ.get("BIND") or "127.0.0.1"
    token = os.environ.get("BUDGET_TOKEN") or None
    if bind not in ("127.0.0.1", "localhost") and not token:
        print("FATAL: non-loopback bind requires BUDGET_TOKEN (fail closed).")
        sys.exit(2)
    store = Store(data_dir)
    srv = ThreadingHTTPServer((bind, port), make_handler(store, token))
    print("BUDGET_PUBLIC_READY v03.1 bind=%s port=%d data=%s auth=%s" % (
        bind, port, data_dir, "on" if token else "local-open"))
    srv.serve_forever()

if __name__ == "__main__":
    main()
