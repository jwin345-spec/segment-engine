# segment-engine

[![CI](https://github.com/jwin345-spec/segment-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/jwin345-spec/segment-engine/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](./LICENSE)

A small service that keeps **customer segments up to date in real time** as events arrive,
and emits `segment.entered` / `segment.exited` webhooks for downstream automations (a
welcome flow, a win-back email, a discount for big spenders).

You define segments in a JSON DSL ("placed 2+ orders in the last 30 days and lives in the
US"). You send events. Each event updates per-customer rolling aggregates, re-evaluates only
the segments it can affect, and writes any membership change together with an outbox row in
one transaction. A sweeper handles the changes that happen with no event at all: a customer
whose last qualifying order is now 31 days old leaves the segment on time.

Built with Python 3.11+, FastAPI, SQLAlchemy 2 (async), Pydantic 2 and httpx. SQLite for
local work; PostgreSQL via the database URL.

## Why

Segment membership is usually computed by a periodic batch query over all events. That is
simple and works until automations depend on it:

- **Latency.** A nightly job means the "abandoned browse" email goes out a day late.
- **Cost.** Recomputing every segment over the full event history gets slower as history
  grows, though almost nothing changed since the last run.
- **Enter/exit is the useful signal.** Automations react to transitions, not to a list.
  Deriving transitions by diffing snapshots is fragile, and a crash between "update the
  table" and "publish the notification" loses or duplicates them.
- **Time is an input.** "In the last 30 days" changes truth value at midnight with no
  event to trigger anything.
- **Events arrive late, twice and out of order.** Webhook retries, mobile clients that
  come back online, and backfilled imports all happen in practice.

## How it works

```text
POST /events
   │
   ├─ dedupe on event id ─────────────► duplicate: no-op
   │
   ├─ lock customer row
   ├─ upsert traits (last-write-wins by event time)
   ├─ add to daily aggregate buckets (count + sum of each numeric property)
   │
   ├─ which segments can this event affect?
   │     index: event type → segments, attribute → segments
   │
   ├─ evaluate those segments (compiled closures over attributes + buckets)
   │     → member?   → next_evaluation_at (when a window can expire)
   │
   └─ write membership rows + outbox rows ── one transaction ──┐
                                                               │
 sweeper: memberships with next_evaluation_at <= now ──────────┤ (same write path)
 backfill: one segment over all existing customers ────────────┘
                                                               │
                                                     outbox table
                                                               │
                                dispatcher: ordered, signed, retried webhook delivery
```

### Aggregates instead of rescanning history

Each event adds to a per-customer bucket for its type and UTC day: one bucket for the plain
count, and one per numeric property (`total`, `quantity`, ...) holding count and sum. A
condition like "sum of `placed_order.total` over 90 days" reads at most 90 small rows for
one customer, however long the history is. Buckets older than the longest allowed window
(365 days) are pruned by the sweeper.

Buckets are keyed by **event time**, so a late event lands in the day it happened and
counts towards exactly the windows it belongs to.

### Incremental evaluation

Definitions are compiled once into closures plus metadata: the event types and top-level
attributes each segment reads, and the windows it needs. On each event the engine
re-evaluates only segments that read that event type or an attribute the event actually
changed. An `identify` event that sets `plan` to the value it already had evaluates nothing.
A customer's very first event evaluates every segment, since a segment such as
"no email on file" can match a customer no event mentions.

### Time-based exits (and entries)

Every evaluation also returns `next_evaluation_at`: the next midnight at which a bucket the
segment reads drops out of its window, or a date attribute crosses a relative-date boundary.
Without new events, nothing can change before then.
The sweeper re-evaluates memberships that are due. This covers both directions:

- `placed_order count >= 2 in 30 days`: the customer **exits** when the older order ages out.
- `viewed_product in 30 days and not placed_order in 7 days`: the customer **enters** once
  the order is more than 7 days old.

A membership row exists while the customer is a member or a re-check is scheduled, and is
removed once neither is true.

### Transactional outbox

Membership changes and their notifications are written in the same database transaction as
the event itself. If any part fails, all of it rolls back, including the dedupe record, so
the client can retry the same event id. There is no window where a membership changed but
its notification was lost, or the other way round.

The dispatcher delivers outbox rows to the configured webhook URLs:

- **HMAC-SHA256 signature** over the timestamp and the exact body bytes.
- **Retries with exponential backoff**, up to `MAX_DELIVERY_ATTEMPTS`; then the row is
  marked `dead` with the last error kept on the row.
- **Per-target progress:** with several URLs, a retry only re-sends to the ones that failed.
- **Ordering per customer and segment:** an `exited` waits while the `entered` before it is
  still pending, so a receiver never sees them reversed.
- **At-least-once:** each message has a stable `id` (also in `X-Segment-Engine-Message-Id`)
  for receivers to deduplicate on.

## Segment DSL

A segment has an `id` (lowercase slug), a `name`, an optional `description` and a
`condition` tree. Unknown keys are rejected everywhere, so a typo is an error rather than a
silently ignored filter. Trees are limited to depth 10 and 100 nodes.

### Boolean nodes

| Node                       | Meaning                       |
| -------------------------- | ----------------------------- |
| `{"all": [c1, c2, ...]}`   | every child is true           |
| `{"any": [c1, c2, ...]}`   | at least one child is true    |
| `{"not": c}`               | the child is false            |

### Attribute conditions

`{"attribute": "<path>", "op": "<op>", "value": ...}`. The path may be dotted
(`address.country`) to reach into nested objects.

| `op`                       | `value`            | True when                                             |
| -------------------------- | ------------------ | ----------------------------------------------------- |
| `eq` / `neq`               | scalar             | equal / not equal (a missing attribute is "not equal") |
| `in`                       | non-empty list     | the attribute equals one of the values                |
| `gt` `gte` `lt` `lte`      | number             | numeric comparison; false for missing or non-numbers  |
| `exists`                   | none               | present and not `null`                                |
| `contains`                 | scalar             | substring of a string, or element of a list           |
| `in_last_days`             | days, 1..36500     | the date is today or one of the N-1 days before it    |
| `at_least_days_ago`        | days, 1..36500     | the date is N or more days before today               |

Comparisons keep JSON types apart: `true` does not equal `1`, and `"30"` does not equal `30`.

The two relative-date operators read the attribute as an ISO 8601 string (`"2026-03-10"` or
`"2026-03-10T22:00:00-05:00"`), convert it to a UTC day and compare whole days. A datetime
without an offset is taken as UTC. A missing or unparseable value is false for both, and so
is a future date. The sweeper moves customers in and out at midnight UTC with no new event.

### Event conditions

`{"event": "<type>", "measure": "count" | "sum", "field": "<property>", "op": "<op>",
"value": <number>, "within_days": <1..365>}`

- `measure` defaults to `count`, `op` to `gte` and `value` to `1`, so
  `{"event": "viewed_product", "within_days": 7}` means "at least one in the last 7 days".
- `sum` requires `field`, a numeric top-level event property. `count` must not have one, and
  compares against a whole number.
- `op` is one of `eq`, `gt`, `gte`, `lt`, `lte`.
- A window of N days is **today (UTC) plus the previous N-1 days**.

### Examples

Placed 2+ orders in the last 30 days, in the US or Canada
([examples/repeat_buyers.json](./examples/repeat_buyers.json)):

```json
{
  "all": [
    {"attribute": "country", "op": "in", "value": ["US", "CA"]},
    {"event": "placed_order", "measure": "count", "op": "gte", "value": 2, "within_days": 30}
  ]
}
```

Spent more than 200 in the last 90 days ([examples/big_spenders.json](./examples/big_spenders.json)):

```json
{"event": "placed_order", "measure": "sum", "field": "total", "op": "gt", "value": 200, "within_days": 90}
```

Viewed a product but did not order within 7 days
([examples/browsed_not_bought.json](./examples/browsed_not_bought.json)):

```json
{
  "all": [
    {"event": "viewed_product", "within_days": 7},
    {"not": {"event": "placed_order", "within_days": 7}},
    {"not": {"attribute": "email_opt_out", "op": "eq", "value": true}}
  ]
}
```

Signed up 14 or more days ago and never ordered in the last year
([examples/lapsed_signups.json](./examples/lapsed_signups.json)):

```json
{
  "all": [
    {"attribute": "signed_up_at", "op": "at_least_days_ago", "value": 14},
    {"not": {"event": "placed_order", "within_days": 365}}
  ]
}
```

Invalid definitions are rejected with a `422` that points at the offending node:

```json
{"detail": [{"loc": ["body", "condition", "event"],
             "msg": "Value error, 'sum' needs a 'field' (a numeric event property)", ...}]}
```

`segment-engine validate path/to/segment.json` runs the same validation offline.

## Quick start

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
segment-engine serve --port 8000
```

Create a segment:

```bash
curl -s localhost:8000/segments -H 'content-type: application/json' \
  -d @examples/repeat_buyers.json
```

Send events, one at a time or in a batch. `traits` upserts profile attributes:

```bash
curl -s localhost:8000/events -H 'content-type: application/json' -d '{
  "events": [
    {"id": "evt_1", "customer_id": "cus_42", "type": "placed_order",
     "properties": {"total": 80}, "traits": {"country": "US"}},
    {"id": "evt_2", "customer_id": "cus_42", "type": "placed_order",
     "properties": {"total": 45.5}}
  ]}'
# (abbreviated)
# {"accepted": 2, "duplicates": 0, "rejected": 0, "results": [
#   {"id": "evt_1", "status": "accepted", "changes": []},
#   {"id": "evt_2", "status": "accepted",
#    "changes": [{"segment_id": "repeat_buyers", "change": "entered"}]}]}
```

Add `"occurred_at": "<ISO 8601>"` to record when an event happened if it is sent late.
Sending `evt_2` again is a no-op (`"status": "duplicate"`). Then:

```bash
curl -s localhost:8000/customers/cus_42/segments
curl -s 'localhost:8000/segments/repeat_buyers/members?limit=100'
```

To receive webhooks, set `SEGMENT_ENGINE_WEBHOOK_URLS` and `SEGMENT_ENGINE_WEBHOOK_SECRET`
before starting the server. Interactive API docs are at `http://localhost:8000/docs`.

### Backfilling a new segment

A new segment starts empty and fills as events arrive. To evaluate it for customers who
already exist:

```bash
segment-engine backfill repeat_buyers               # writes segment.entered notifications
segment-engine backfill repeat_buyers --no-notify   # memberships only, no outbox rows
```

Backfill works customer by customer in short transactions under the same per-customer lock
as ingestion, so it can run next to a live server. Re-running it is safe; customers whose
membership is already correct produce no changes.

## API

| Method | Path                         | Description                                                    |
| ------ | ---------------------------- | -------------------------------------------------------------- |
| POST   | `/segments`                  | Create a segment. `422` with details if invalid, `409` if the id exists. |
| GET    | `/segments`                  | List segments.                                                 |
| GET    | `/segments/{id}`             | One segment, including `backfilled_at`.                        |
| GET    | `/segments/{id}/members`     | Current members, keyset-paginated: `limit` (1-1000), `cursor`. |
| POST   | `/events`                    | One event, or `{"events": [...]}` (up to 500). Per-event status: `accepted`, `duplicate` or `rejected`. |
| GET    | `/customers/{id}/segments`   | Segments the customer is in, with `entered_at`.                |
| GET    | `/healthz`                   | Liveness, including a database round trip.                     |

Event fields: `id` (idempotency key), `customer_id`, `type`, `occurred_at` (optional,
defaults to receive time; more than `MAX_CLOCK_SKEW_SECONDS` in the future is rejected),
`properties` (numeric ones are aggregated), `traits` (profile upsert; `null` removes a key).

## Webhooks

```http
POST /your/endpoint
Content-Type: application/json
X-Segment-Engine-Message-Id: 0b6c5c1e-...
X-Segment-Engine-Signature: t=1773144000,v1=5d41402abc4b2a76b9719d911017c592...

{"customer_id":"cus_42","id":"0b6c5c1e-...","occurred_at":"2026-03-10T12:00:00.000Z",
 "segment_id":"repeat_buyers","trigger":{"event_id":"evt_2","kind":"event"},
 "type":"segment.entered"}
```

`trigger.kind` is `event`, `schedule` (sweeper) or `backfill`. Any 2xx counts as delivered.
To verify, compute HMAC-SHA256 with the shared secret over `"<t>.<raw body>"` and compare
with `v1`, rejecting old timestamps. `segment_engine.outbox.verify` does exactly that:

```python
from segment_engine.outbox import verify

ok = verify(secret, request_body_bytes, request.headers["X-Segment-Engine-Signature"])
```

## Configuration

All settings are environment variables. See [.env.example](./.env.example).

| Variable                                    | Default                                    |
| ------------------------------------------- | ------------------------------------------ |
| `SEGMENT_ENGINE_DATABASE_URL`               | `sqlite+aiosqlite:///./segment_engine.db`  |
| `SEGMENT_ENGINE_WEBHOOK_URLS`               | empty (comma-separated list)               |
| `SEGMENT_ENGINE_WEBHOOK_SECRET`             | empty (required when URLs are set)         |
| `SEGMENT_ENGINE_MAX_DELIVERY_ATTEMPTS`      | `8`                                        |
| `SEGMENT_ENGINE_RETRY_BACKOFF_SECONDS`      | `5` (doubles per attempt, capped at 1 h)   |
| `SEGMENT_ENGINE_SWEEP_INTERVAL_SECONDS`     | `60`                                       |
| `SEGMENT_ENGINE_DISPATCH_INTERVAL_SECONDS`  | `1`                                        |
| `SEGMENT_ENGINE_MAX_CLOCK_SKEW_SECONDS`     | `300`                                      |
| `SEGMENT_ENGINE_RUN_BACKGROUND`             | `true` (sweeper + dispatcher in the server) |

For PostgreSQL: `pip install -e ".[postgres]"` and set
`SEGMENT_ENGINE_DATABASE_URL=postgresql+asyncpg://user:pass@host/db`.

## Design decisions

- **Per-customer serialization.** Every write for a customer (ingest, sweep, backfill)
  first takes that customer's row lock (`SELECT ... FOR UPDATE` on PostgreSQL). Aggregate
  increments and membership diffs are then plain read-modify-write with no lost updates,
  and no dialect-specific upserts are needed. On SQLite, which has a single writer anyway,
  write transactions use `BEGIN IMMEDIATE` and an in-process lock.
- **Idempotency in the same transaction.** The event row is the dedupe record and is
  written in the same transaction as its effects. A crash can never leave an event
  "seen" but not applied.
- **Out-of-order tolerance without reordering.** Aggregates are sums, so arrival order does
  not matter for them. Traits use last-write-wins per attribute by event time, so a late,
  older `identify` cannot overwrite a newer value. The final membership is the same
  whatever order events arrive in; only the intermediate enter/exit notifications can differ.
- **Day buckets.** Windows have day resolution in UTC. That bounds storage and read cost
  (one row per customer, event type, field and day) and makes expiry times exact and
  predictable: midnight UTC.
- **Conservative re-check times.** `next_evaluation_at` is the next moment any bucket the
  segment reads leaves its window or any relative-date condition flips. The result may not
  change then, but it cannot change at any other time without an event. That keeps the
  scheduler correct for `not`, `lt` and negative sums (refunds) without per-operator
  reasoning.
- **Immutable definitions.** Segments cannot be edited, only created. Changing semantics
  under existing members would need a migration story (re-evaluate everyone, decide what to
  notify). Creating a new segment and backfilling it makes that explicit.

## Limitations

- No segment update or delete endpoints (see above), and no authentication on the API.
- Windows are whole UTC days, not rolling hours. Per-tenant time zones are not supported.
- Sums are aggregated for top-level numeric event properties only, stored as floating point.
  Money amounts should be sent in minor units (cents) if exact totals matter.
- Relative-date operators count whole UTC days too, so there is no hour-level "24 hours ago".
- The `events` table keeps every event id forever for deduplication; there is no retention
  job for it yet.
- The schema is created at startup (`SEGMENT_ENGINE_CREATE_SCHEMA=true`). A real deployment
  would use migrations (Alembic).
- Tests run against SQLite. The PostgreSQL code path (row locks via `FOR UPDATE`) is written
  for it but not exercised in CI.
- Multiple server processes are supported in principle (row locks, leased outbox claims,
  segment registry re-synced before each ingest), but this has not been load-tested.

## Project layout

```text
src/segment_engine/
  dsl.py         segment definition models and validation (Pydantic)
  evaluator.py   compile definitions to closures; aggregate windows; next re-check time
  registry.py    compiled segments indexed by event type and attribute
  engine.py      ingestion, membership + outbox writes, sweeper, backfill
  outbox.py      webhook dispatcher, HMAC signing and verification
  db.py          schema (segments, customers, events, buckets, memberships, outbox)
  app.py         FastAPI routes and background loops
  schemas.py     API request/response models
  clock.py       system and manual clocks
  __main__.py    CLI: serve, backfill, validate
examples/        sample segment definitions
tests/           DSL, evaluator, ingestion, windows, outbox, backfill and API tests
```

## Development

```bash
pytest           # offline: SQLite in a temp dir, webhooks via httpx.MockTransport
ruff check . && ruff format --check .
mypy
```

Time-dependent tests use `ManualClock`, so window expiry is tested by moving the clock to
the exact second before and after midnight rather than by sleeping.

## License

MIT
