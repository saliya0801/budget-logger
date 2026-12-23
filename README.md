# Budget Tension Logger v03.1

Single-file Python (stdlib only, zero dependencies) service that watches a
repeating numeric metric (for example an AI usage percentage) and surfaces
TIME TENSION: when it was last updated (last_done), its expected interval,
when it is next due, and how overdue it is (minutes). Needs are reported as
cards; zero tension stays silent (data is still recorded).

Requires Python 3.12+.

## Quick start

    python budget_logger_public_v03_1.py [port] [data_dir]

- Defaults: port 8787, data_dir `budget_public_data`.
- First run seeds 48 synthetic demo rows (tagged `source=demo`). Demo rows
  are display-only: they never join metrics, and live writers cannot claim
  `source=demo` (reserved). Once the first real sample lands, every metric
  uses real rows only.
- On loopback (default bind 127.0.0.1) the service runs without a token in
  local trial mode. Dashboard: http://localhost:8787/

## Security model

- Every endpoint except `/healthz` and `/login` requires owner auth.
- Scripts: `X-Budget-Token: <token>` or `Authorization: Bearer <token>`.
- Browsers: open `/login`, enter the owner token once; an HttpOnly,
  SameSite=Strict session cookie is set (12 h TTL, in-memory, single
  process). `POST /logout` ends the session. Tokens are never accepted in
  URLs and never written to logs. Set `COOKIE_SECURE=1` when running behind
  TLS so the cookie carries the Secure flag.
- Fail closed: a non-loopback `BIND` without `BUDGET_TOKEN` refuses to
  start (exit code 2).
- Terminate TLS at your platform's proxy (e.g. Railway); the service
  itself speaks plain HTTP.

## Configuration

CLI arguments override environment variables.

| Setting      | Env var        | Default             |
|--------------|----------------|---------------------|
| Port         | `PORT`         | 8787                |
| Data dir     | `DATA_DIR`     | budget_public_data  |
| Bind address | `BIND`         | 127.0.0.1           |
| Owner token  | `BUDGET_TOKEN` | none (loopback only)|
| Cookie Secure| `COOKIE_SECURE`| unset              |

`config.json` in the data dir holds `interval_sec` (default 600), written
atomically (temp file + replace).

## Feeding samples

    curl -X POST http://localhost:8787/sample \
         -H "X-Budget-Token: $TOKEN" \
         -d '{"usage_percentage": 12.5}'

Allowed keys: `ts` (ISO 8601 datetime, default now UTC), `usage_percentage`
(required, finite number), `initial_budget` (finite number), `currency`
(1-8 chars), `reset_at` (ISO 8601 datetime), `source` (1-32 chars, `demo`
reserved).

Rejected before anything is written (HTTP 400): booleans, NaN/Infinity,
duplicated JSON keys, unknown keys, date-only timestamps, malformed
timestamps, timestamps more than 300 s in the future, out-of-order samples
(ts must be newer than the last real sample).

Timezone policy: timestamps without an offset are read as UTC; all stored
timestamps (`ts` and `reset_at`) are canonicalized to UTC before comparison
and storage, so the same instant written with a different offset is not
misread as a new budget cycle.

## Write transaction

A sample is one transaction under a single lock: shape validation, ordering
check against the current real head, period/episode decision, retention
pruning, torn-tail repair, append, flush+fsync, and read-back. The request
is answered 2xx only after the written line is confirmed readable from
disk. If a storage error leaves the outcome uncertain (for example a fault
between write and confirmation), the in-memory snapshot is resynchronized
from disk before the request fails with 5xx. If recovery reads also fail,
keep the last readable snapshot and refuse new writes until a recovery
read succeeds. A 5xx may mean an uncertain write: inspect the curve before
retrying. The health endpoint indicates process availability, not disk durability. Torn/partial tail bytes are quarantined to
`curve_torn_evidence.log` (evidence preserved) before the next append.

## Endpoints

- `GET /healthz` → `{"ok":true}` (no auth)
- `GET /login` → owner login form (no auth)
- `POST /login` → sets session cookie, 303 to `/` (no auth)
- `POST /logout` → ends the session
- `GET /` → dashboard page (auth)
- `GET /cards.json` → current need card, `budget_need_card_v03` schema (auth)
- `GET /curve.jsonl` → the last 500 samples, one JSON per line (auth)
- `POST /sample` → append one sample, returns the current card (auth)

## Schemas

curve row: `ts, usage_percentage, initial_budget, currency, period,
period_reason, episode, reset_at, err, source`.

- `period` increments on a budget reset (`period_reason` =
  `reset_at_change` or `usage_drop`); a missing `reset_at` carries the last
  known value forward instead of erasing reset lineage.
- `episode` is durable state derived from committed rows: it advances only
  on a successful overdue -> ok transition.

card (`budget_need_card_v03`, a standalone public format):
`schema, need_id, ts, who, status (ok|overdue|no_data), need, resource,
tension{last_done, interval_sec, next_due, overdue_min}, meter{
usage_percentage, initial_budget, currency, reset_at, period,
pct_delta_points, pct_delta_anchor_age_sec}, next_step, decision_owner,
report`.

- `need_id` = `budget-need-<episode>`, stable for the whole duration of an
  overdue episode, across restarts.
- `pct_delta_points` is the percentage-point change since the newest sample
  at least 1 h old in the same period; `pct_delta_anchor_age_sec` labels the
  actual anchor duration (not a per-hour rate).
- `report` is true only when overdue (unrounded decision).
- With no real samples: `status=no_data`, `meter=null` (synthetic demo
  values are never presented as observed data).

## Limits and retention

- Request body cap 4096 bytes (413 over).
- Socket inactivity timeout 10 s; at most 16 in-flight authorized requests
  (503 over). Accepted-socket count relies on upstream limits.
- Storage capped by rows (100000) and file size (32 MiB); pruning accounts
  for the incoming row, so both caps hold after every append. At a cap the
  oldest half is pruned by atomic replacement.
- Ordinary appends avoid full-disk scans; the store retains an in-memory
  snapshot (single process, single replica). Recovery and pruning may scan
  the file; filtering the snapshot can scale with row count.
- Export: `GET /curve.jsonl` (last 500) or copy `curve.jsonl` while stopped.

## Persistence

State = `curve.jsonl` + `config.json` inside the data dir. A restart without
a mounted volume loses data. For real use, mount a volume and point
`DATA_DIR` at it; stateless runs are for demos and local trials only.

## License

License: MIT.
