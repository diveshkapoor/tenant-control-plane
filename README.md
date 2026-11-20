# Tenant Provisioning Control Plane

An HTTP control plane for provisioning multi-tenant customer environments
asynchronously, plus a worker simulator that does the pretend provisioning.

Creating, updating or deleting a tenant writes the tenant **and** a task **and**
an outbox event in one database transaction. A background relay publishes the
event only once that transaction has committed. A worker picks the task up, does
the work, and reports progress back over the broker; the control plane applies
those reports to the task and, when a task finishes, to the tenant.

Python 3.13 · FastAPI · PostgreSQL · RabbitMQ · asyncpg · aio-pika

---

## Quick start

```bash
git clone <this-repo> && cd tenant-control-plane
```

```bash
make up
```

```bash
make test
```

`make up` builds the images and boots Postgres, RabbitMQ, the control plane and
the worker, then waits until the API answers. `make test` runs the whole
suite — unit, integration and end-to-end — in containers, against its own
throwaway Postgres and RabbitMQ.

Nothing else needs installing: Docker and `make` are the only prerequisites.

| | |
|---|---|
| API | <http://localhost:8080> |
| OpenAPI / Swagger UI | <http://localhost:8080/docs> |
| RabbitMQ management UI | <http://localhost:15672> (guest / guest) |

Then watch a tenant go through its whole life:

```bash
make demo
```

`make help` lists every target.

---

## Contents

- [Architecture](#architecture)
- [State machines](#state-machines)
- [HTTP API](#http-api)
- [Errors](#errors)
- [Messaging contract](#messaging-contract)
- [Design decisions and trade-offs](#design-decisions-and-trade-offs)
- [Reproducing the negative scenarios](#reproducing-the-negative-scenarios)
- [Testing](#testing)
- [Quality gates](#quality-gates)
- [Configuration](#configuration)
- [Repository layout](#repository-layout)
- [Local development without containers](#local-development-without-containers)
- [Known limitations](#known-limitations)

---

## Architecture

```mermaid
flowchart LR
    client(["client"])

    subgraph cp["control plane process"]
        direction TB
        api["HTTP API"]
        svc["services<br/>+ state machines"]
        relay["outbox relay"]
        consumer["progress consumer"]
    end

    subgraph pg["PostgreSQL"]
        direction TB
        tenants[("tenants")]
        tasks[("tasks")]
        outbox[("outbox")]
        ledger[("processed_task_updates")]
    end

    subgraph mq["RabbitMQ"]
        direction TB
        tasksq["control-plane.tasks"]
        progressq["control-plane.task-updates"]
        dlq["dead-letter queues"]
    end

    worker["worker simulator<br/>separate process"]

    client -->|REST| api
    api --> svc
    svc -->|"ONE transaction:<br/>tenant + task + event"| tenants
    svc --> tasks
    svc --> outbox
    outbox -->|"claim committed rows"| relay
    relay -->|"publish, confirmed"| tasksq
    tasksq --> worker
    worker -->|"in_progress, then<br/>done or failed"| progressq
    progressq --> consumer
    consumer --> ledger
    consumer -->|"apply to task,<br/>then tenant"| tasks
    consumer -.->|poison| dlq
    worker -.->|poison| dlq
```

Two processes, sharing nothing but the broker and the message schema. Four
components inside the control plane:

| Component | Responsibility |
|---|---|
| **HTTP API** | Validates requests, renders responses and errors. No business rules. |
| **Services** | Own transactions. Apply the state machines. Stage events. |
| **Outbox relay** | The only thing that publishes. Drains committed events onto the broker. |
| **Progress consumer** | Applies worker reports. Idempotent, order-tolerant, retrying. |

The dependency graph runs strictly one way, which is what keeps the state
machine testable without any I/O at all:

```
contracts      wire schema + topology names (depends on nothing but Pydantic)
    │
broker         the Broker port + RabbitMQ and in-memory implementations
telemetry      logging and correlation ids
    │
    ├── controlplane     API · domain · repositories · relay · consumer
    └── worker           the simulator
```

`contracts` is the only thing both processes import. In a real deployment it
would be a published, versioned library so the two services could be released
independently — keeping it dependency-free is what makes that possible.

### The write path, in order

1. `POST /v1/tenants` arrives.
2. One transaction: `INSERT` the tenant, `INSERT` its `accepted` task, `INSERT`
   the event into `outbox`.
3. **Commit.**
4. The handler nudges the relay and returns `201`.
5. The relay claims the committed outbox row and publishes it, waiting for the
   broker to confirm.
6. The worker consumes it, publishes `in_progress`, works, publishes
   `done`/`failed`, and only then acknowledges the task message.
7. The consumer applies each report to the task and, on a terminal outcome, to
   the tenant.

Steps 2 and 5 cannot be reordered and step 5 cannot happen without step 3. That
is the whole point of the outbox; see
[the trade-off below](#1-a-transactional-outbox-rather-than-publishing-from-the-handler).

---

## State machines

The prose in the requirements is authoritative; these diagrams render it. Both
machines live in [`src/controlplane/domain/state.py`](src/controlplane/domain/state.py)
as pure functions and are tested exhaustively over their entire input space.

### Tenant

```mermaid
stateDiagram-v2
    [*] --> provisioning : POST /v1/tenants
    provisioning --> active : deploy done
    provisioning --> failed : deploy failed
    active --> updating : PATCH
    updating --> active : update done
    updating --> failed : update failed
    active --> destroying : DELETE
    failed --> destroying : DELETE
    destroying --> destroyed : destroy done
    destroying --> failed : destroy failed
    destroyed --> [*]
```

`failed` is reachable from all three in-flight statuses, and is not a dead
end — a tenant whose provisioning failed can still be destroyed.

### Task

```mermaid
stateDiagram-v2
    [*] --> accepted : created by a tenant mutation
    accepted --> in_progress : worker report
    in_progress --> done : worker report
    in_progress --> failed : worker report
    accepted --> done : worker report (see note)
    accepted --> failed : worker report (see note)
    done --> [*]
    failed --> [*]
```

The two dashed-in transitions straight from `accepted` are a deliberate
addition; see
[order tolerance](#3-order-tolerance-is-a-rank-comparison-not-a-transition-table).

### At most one open task per tenant

This is not enforced by a lock or a counter. It falls out of the guards:

- a mutation is permitted only from a **settled** status (`active`, or `failed`
  for delete);
- performing it moves the tenant to an **in-flight** status
  (`provisioning`, `updating`, `destroying`);
- no mutation is permitted from an in-flight status.

So while a task is open, no second task can be created. The schema carries a
partial unique index that **asserts** this invariant rather than implementing
it, so if a future change ever let two open tasks through, the second `INSERT`
would fail loudly instead of quietly corrupting a tenant's lifecycle:

```sql
CREATE UNIQUE INDEX tasks_one_open_per_tenant_idx
    ON tasks (tenant_id)
    WHERE status IN ('accepted', 'in_progress');
```

---

## HTTP API

Base path `/v1`. Full interactive reference at
<http://localhost:8080/docs> once the stack is up.

| Method | Path | Status | Purpose |
|---|---|---|---|
| `POST` | `/v1/tenants` | `201` | Create a tenant; starts provisioning |
| `GET` | `/v1/tenants` | `200` | List tenants, newest first |
| `GET` | `/v1/tenants/{id}` | `200` | Get one tenant |
| `PATCH` | `/v1/tenants/{id}` | `200` | Partial update; requires `version` |
| `DELETE` | `/v1/tenants/{id}` | `202` | Begin destroying |
| `GET` | `/v1/tenants/{id}/tasks` | `200` | That tenant's tasks |
| `GET` | `/v1/tasks` | `200` | List tasks |
| `GET` | `/v1/tasks/{id}` | `200` | Get one task |
| `GET` | `/healthz` | `200` | Liveness — no dependency checks |
| `GET` | `/readyz` | `200`/`503` | Readiness — database + outbox backlog |

Tasks are **read-only** over HTTP. There is no `POST /v1/tasks`: a client
creating or advancing a task would bypass the tenant state machine entirely.
Tasks come into existence through the tenant endpoints and move only through
worker reports.

### Why those status codes

- **`POST` → `201`**, with a `Location` header. The tenant record exists the
  moment the call returns; only its *provisioning* is asynchronous.
- **`PATCH` → `200`**, returning the new representation. It genuinely does
  change the resource synchronously — name, status and version all move — so
  returning the result is accurate.
- **`DELETE` → `202`**, with a body. Nothing has been deleted. The tenant moves
  to `destroying` and still exists until the worker finishes. `204 No Content`
  would be a lie and `200 OK` would suggest the work was done.

### Pagination

Keyset (cursor), not offset. Offset pagination over a list that is being written
to while it is read silently skips and repeats rows; a cursor over the same
tuple the index is ordered by — `(created_at, id)` — gives each page a stable
starting point.

```
?limit=25&cursor=<opaque>
```

Responses are `{"items": [...], "next_cursor": "..."}`. `next_cursor` is `null`
on the last page, so a client never needs a trailing empty request to discover
it has reached the end. The query over-fetches by one row to work that out.
Cursors are opaque base64 JSON; an unparseable one is a `400`, never a `500`.

### Filtering

| Endpoint | Filters |
|---|---|
| `GET /v1/tenants` | `status` (repeatable), `slug` (exact) |
| `GET /v1/tasks` | `tenant_id`, `type` (repeatable), `status` (repeatable) |
| `GET /v1/tenants/{id}/tasks` | `type` (repeatable), `status` (repeatable) |

Repeatable parameters are OR-ed: `?status=active&status=failed`.

### Examples

Create a tenant:

```bash
curl -i -X POST http://localhost:8080/v1/tenants \
  -H 'content-type: application/json' \
  -d '{"slug":"acme-prod","name":"Acme Production"}'
```

```http
HTTP/1.1 201 Created
Location: /v1/tenants/7b7d566f-bdbf-4bbb-96b2-74bdd0152570
X-Request-Id: f05ad6c4-c64f-44f7-b78c-cabc6eb8911e
```

```json
{
  "id": "7b7d566f-bdbf-4bbb-96b2-74bdd0152570",
  "slug": "acme-prod",
  "name": "Acme Production",
  "status": "provisioning",
  "version": 1,
  "current_task_id": "9c43b690-4356-4ace-9ebb-13f7548f7538",
  "created_at": "2026-11-20T08:15:24.573Z",
  "updated_at": "2026-11-20T08:15:24.573Z"
}
```

`current_task_id` is the open task driving this tenant. Poll it, or poll the
tenant, while the status is in-flight. It is a single nullable id rather than a
list precisely because at most one open task can exist.

A moment later the worker has finished:

```bash
curl -s http://localhost:8080/v1/tenants/7b7d566f-bdbf-4bbb-96b2-74bdd0152570
```

```json
{
  "status": "active",
  "version": 2,
  "current_task_id": null,
  "updated_at": "2026-11-20T08:15:25.020Z"
}
```

Update it, passing the version you last read:

```bash
curl -X PATCH http://localhost:8080/v1/tenants/$TENANT_ID \
  -H 'content-type: application/json' \
  -d '{"version":2,"name":"Acme Renamed"}'
```

`version` is required on `PATCH`. There is no "just overwrite" mode, because
offering one makes a lost update possible.

Destroy it (optimistic locking is optional here — supply `?version=` and it is
enforced, omit it and the tenant is destroyed at whatever version it is now):

```bash
curl -X DELETE "http://localhost:8080/v1/tenants/$TENANT_ID?version=4"
```

List and filter:

```bash
curl -s "http://localhost:8080/v1/tenants?status=active&status=failed&limit=10"
curl -s "http://localhost:8080/v1/tasks?tenant_id=$TENANT_ID&status=done"
curl -s "http://localhost:8080/v1/tenants/$TENANT_ID/tasks"
```

---

## Errors

Every non-2xx response has the same shape. There is one exception handler for
the whole service, so no route formats an error and no route can invent an
off-contract code.

```json
{
  "error": {
    "code": "tenant_version_conflict",
    "message": "tenant is at version 2, request carried 99",
    "details": {
      "id": "7b7d566f-bdbf-4bbb-96b2-74bdd0152570",
      "expected_version": 99,
      "current_version": 2
    },
    "request_id": "706d5bb2-8f03-4173-9b08-82ca2b13f3e4"
  }
}
```

`code` is the contract — branch on it. `message` is for humans and may change.
`details` carries structured extras for that specific failure.  `request_id`
echoes the request's `X-Request-Id` (or a generated one) and appears on every
log line for that request.

| `code` | HTTP | When |
|---|---|---|
| `tenant_not_found` | 404 | No tenant with that id |
| `task_not_found` | 404 | No task with that id |
| `not_found` | 404 | No such route |
| `method_not_allowed` | 405 | Wrong method for an existing route |
| `tenant_already_exists` | 409 | Slug is taken, **including by a destroyed tenant** |
| `tenant_update_not_allowed` | 409 | The tenant's status forbids this mutation |
| `tenant_version_conflict` | 409 | The client's `version` is not current |
| `validation_error` | 422 | Body or query parameters failed validation |
| `bad_request` | 400 | Malformed request, e.g. an undecodable cursor |
| `internal_error` | 500 | Unhandled — a bug. Details are never leaked |

**Why 409 and not 422** for the three conflict cases: the request is well-formed
and would have been valid a moment earlier. It conflicts with current state,
which is exactly what 409 means, and it tells a client the right reaction is to
re-read and retry rather than to fix the payload.

**`tenant_update_not_allowed` covers `DELETE` too.** The code names the class of
failure — "you cannot mutate this tenant from where it currently is" — and
`details` carries `current_status` and `allowed_from`, so a client can tell its
caller what to wait for:

```json
{
  "code": "tenant_update_not_allowed",
  "details": {
    "mutation": "destroy",
    "current_status": "provisioning",
    "allowed_from": ["active", "failed"]
  }
}
```

**Error precedence** when several guards fail at once on a mutation:
missing tenant → stale version → disallowed status. Version comes before status
because a caller holding a stale version is holding a stale view of
*everything*, status included; telling them to re-read is more actionable than
telling them about a status they are no longer looking at. It is also the honest
answer to the canonical race — two `PATCH`es with the same version, where the
loser's view went stale the instant the winner committed.

---

## Messaging contract

Two flows, both JSON over RabbitMQ topic exchanges. Names live in
[`src/contracts/topology.py`](src/contracts/topology.py) so publisher and
consumer cannot disagree.

```
control plane ──> control-plane.tasks            (topic)  routing key task.deploy|update|destroy
                    └─> queue control-plane.tasks          ──> worker
                          dead-letters to control-plane.tasks.dlq

worker        ──> control-plane.task-updates      (topic)  routing key task.progress
                    └─> queue control-plane.task-updates   ──> control plane
                          dead-letters to control-plane.task-updates.dlq
```

Topology is declared by whichever process connects first, and declaration is
idempotent, so there is no startup ordering requirement between them.

### Outbound: `task.dispatched`

The task **is** the event, so `event_id` is the task's own id.

```json
{
  "schema_version": 1,
  "event_type": "task.dispatched",
  "event_id": "9c43b690-4356-4ace-9ebb-13f7548f7538",
  "occurred_at": "2026-11-20T08:15:24.574Z",
  "task": {
    "id": "9c43b690-4356-4ace-9ebb-13f7548f7538",
    "type": "deploy",
    "tenant_id": "7b7d566f-bdbf-4bbb-96b2-74bdd0152570",
    "status": "accepted",
    "created_at": "2026-11-20T08:15:24.573Z",
    "updated_at": "2026-11-20T08:15:24.573Z"
  },
  "tenant": {
    "id": "7b7d566f-bdbf-4bbb-96b2-74bdd0152570",
    "slug": "acme-prod",
    "name": "Acme Production",
    "status": "provisioning",
    "version": 1
  }
}
```

A consumer can recover the task's `id`, `type`, `tenant_id` and `status` from
`task`. The embedded `tenant` snapshot rides along so the worker does not have
to call back into the API for the slug it is about to provision.

### Inbound: `task.progress`

```json
{
  "schema_version": 1,
  "event_type": "task.progress",
  "update_id": "0fdec3ed-b329-5c9e-8ec2-4fca5b8e74d0",
  "task_id": "9c43b690-4356-4ace-9ebb-13f7548f7538",
  "tenant_id": "7b7d566f-bdbf-4bbb-96b2-74bdd0152570",
  "status": "done",
  "occurred_at": "2026-11-20T08:15:25.018Z",
  "attempt": 1,
  "error": null
}
```

`error` is `{"code": ..., "message": ...}` when `status` is `failed`.

**`update_id` is the idempotency key, and it is derived, not random:**

```python
update_id = uuid5(NAMESPACE, f"{task_id}:{status}")
```

This is the trick that makes at-least-once delivery safe. A worker that
publishes `done`, crashes before acknowledging, and republishes `done` after
redelivery produces the **identical** key — so the control plane recognises the
second copy as work it has already done. A random per-publish id would look like
two different updates and the ledger could not deduplicate them. The implied
constraint is that there is at most one meaningful update per `(task, status)`
pair, which holds for this lifecycle.

### Reader tolerance

Messages are parsed with `extra="ignore"`: unknown fields are dropped, so a
newer publisher that adds a field does not turn every message into a poison
message for an older consumer. Breaking changes are signalled by
`schema_version`, which the consumer checks explicitly and **refuses** rather
than guessing at.

HTTP request bodies are the opposite — `extra="forbid"` — so a client that sends
`nmae` is told about it. An interactive caller benefits from strictness; a
message consumer that must keep running across a deploy benefits from leniency.

### Guarantees

| | |
|---|---|
| **Publish after commit** | Structural. The event is a row in the same transaction; a rolled-back transaction takes it with it. |
| **At-least-once, both directions** | Assumed, not fought. Exactly-once delivery does not exist. |
| **Idempotent** | `update_id` ledger written in the same transaction as the effect. |
| **Order-tolerant** | Forward-only state machine; a stale update is acknowledged and dropped. |
| **Retried with backoff** | Transient handler failures: 5 attempts, exponential with jitter. Broker reconnection: `connect_robust`. |
| **Poison-tolerant** | Unparseable, off-version, or still-failing messages go to a dead-letter queue. Never requeued, never fatal. |

---

## Design decisions and trade-offs

### 1. A transactional outbox, rather than publishing from the handler

The requirement is that an event is published *after* the write commits, never
before and never on a rollback. Two systems cannot be committed atomically, so
reordering a handler's `commit()` and `publish()` cannot get there:

- **commit, then publish** — if the process dies in between, the tenant exists
  and no worker will ever hear about it. The tenant is stuck in `provisioning`
  forever.
- **publish, then commit** — worse. A rolled-back transaction leaves a worker
  provisioning a tenant that does not exist.

So the event is written into the same transaction as the tenant and the task, and
a separate relay loop moves committed rows onto the broker:

```
┌─ transaction ──────────────────────────────┐
│  INSERT tenants   ... status=provisioning  │
│  INSERT tasks     ... status=accepted      │
│  INSERT outbox    ... payload=<event>      │
└─ COMMIT ───────────────────────────────────┘
                 ↓  (relay, separately)
   SELECT ... FROM outbox WHERE published_at IS NULL
     FOR UPDATE SKIP LOCKED
                 ↓
   publish (publisher confirms)  →  UPDATE outbox SET published_at = now()
```

- Nothing is published before the commit — the row is not visible until then.
- Nothing is published on a rollback — the row is gone.
- Nothing is lost after a commit — the row is still there on the next pass, even
  across a process restart. There is a test for exactly that.

**Trade-off:** this gives at-least-*once* publication, not exactly-once. The
relay can publish and die before recording that it did, and then publish again.
That is inherent rather than an oversight, and it is why the task id travels with
every event as the worker's deduplication key.

**Latency trade-off:** polling adds latency. Mitigated by having the service
nudge the relay through an `asyncio.Event` after a successful commit, so the
normal case is milliseconds and the poll (250 ms) is the safety net. The nudge is
a pure optimisation — if it never fires, the relay still picks the row up.

`FOR UPDATE SKIP LOCKED` means several control-plane replicas can each run a
relay without publishing the same row twice or blocking each other.

### 2. Optimistic locking in the `WHERE` clause, not in Python

The non-functional requirement is that two simultaneous `PATCH`es with the same
version must not both succeed. A read-check-write would have a window between
the check and the write for the other request to slip through. Instead, every
guard the state machine cares about is in one conditional `UPDATE`:

```sql
UPDATE tenants
   SET name = COALESCE($5, name), status = $4,
       version = version + 1, updated_at = $6
 WHERE id = $1
   AND ($2::integer IS NULL OR version = $2::integer)
   AND status = ANY($3::text[])
RETURNING ...
```

The tenant exists, the version is current, and the status permits the mutation —
checked and written atomically. Of two racing requests carrying the same version,
exactly one can match a row; the other matches nothing. No application lock, no
`SELECT ... FOR UPDATE`, no serialisable isolation.

`RETURNING` nothing means "no row satisfied the guards", and the service then
re-reads the tenant inside the same transaction to work out *which* guard failed
so the client gets a specific contract error instead of a generic conflict.

The same shape drives worker-applied changes, with the expected current status as
the compare-and-swap condition instead of a client version — so a redelivered
terminal update finds the tenant already moved, matches no row, and cannot bump
the version a second time for one logical outcome.

[`scripts/load_test.py`](scripts/load_test.py) demonstrates this against a
running stack from real OS threads. Measured output:

```
1. 30 simultaneous creates of the same slug
   status codes: {201: 1, 409: 29}       error codes: {'tenant_already_exists': 29}
2. 30 simultaneous PATCHes carrying the same version
   status codes: {200: 1, 409: 29}       error codes: {'tenant_version_conflict': 29}
3. 30 simultaneous DELETEs of one tenant
   status codes: {202: 1, 409: 29}       error codes: {'tenant_update_not_allowed': 29}
4. sustained storm: versions observed at each round: [2, 4, 6, 8, 10]
```

Slug uniqueness is settled the same way — by the database. Checking whether a
slug is taken and then inserting is a race; letting a unique index reject the
loser's `INSERT` is not. Rows are never deleted on destroy (the status becomes
`destroyed`), so a plain unique index — not a partial one — keeps a slug
reserved forever.

### 3. Order tolerance is a rank comparison, not a transition table

Delivery is at-least-once and unordered, so the consumer needs an answer for
every possible `(current, incoming)` pair, not just the legal ones. Each status
gets a rank, and an update is applied only if it is **strictly ahead**:

```
accepted 0  →  in_progress 1  →  done 2 / failed 2
```

| Situation | Result |
|---|---|
| `in_progress` arriving after `done` | ignored — would regress |
| any update for an already-terminal task | ignored — terminal is final |
| the same update delivered twice | ignored the second time |
| `done` while still `accepted` | **applied** |

`done` and `failed` share the top rank, so neither can overwrite the other.

That last row is a deliberate departure from the published diagram, which draws
only `accepted → in_progress → done`. The worker always publishes in that order,
but a lost or reordered `in_progress` must not strand the tenant in
`provisioning` forever. A forward *jump* is accepted; only backward and sideways
moves are dropped. The alternative — holding the `done` until its `in_progress`
turns up — trades a stuck tenant for a stuck message, which is worse.

Three independent mechanisms cooperate inside one transaction, which is what
covers the awkward cases as well as the common one:

1. **A row lock on the task** (`SELECT ... FOR UPDATE`) — two deliveries of the
   same update serialise instead of both reading the old status.
2. **The rank comparison** — refuses to move a task backwards.
3. **The idempotency ledger** — `INSERT ... ON CONFLICT DO NOTHING` on
   `update_id`, committed with the effect, so "seen" and "applied" are never out
   of step.

Any one of them stops a double-apply in the common case. Together they also
handle two consumers racing on the same message.

### 4. Three different responses to three different failures

"Resilient" is not one behaviour:

| Failure | Response | Why |
|---|---|---|
| Unparseable or off-version message | Reject immediately, no retries | Retrying a malformed payload cannot help. It goes to the dead-letter queue where a human can look at it. |
| Transient failure applying it (database blip, deadlock, timeout) | Retry in place, exponential backoff with jitter, 5 attempts, then dead-letter | The same message will probably succeed shortly. Jitter matters: without it, every consumer that failed on one blip retries at the same instant and recreates it. |
| Anything unexpected | Log with a stack trace, dead-letter | A bug. The broker adapter also catches anything that escapes the handler, so a bug cannot stop the consumer. |
| Update for a task that does not exist | Dead-letter | The task is committed *before* the event is published, so a real worker can only ever learn of a task that exists. An unknown id is a hand-crafted or corrupted message. |

`requeue=False` on every rejection is the important half: with `requeue=True`, a
message the handler can never process comes straight back and the consumer spins
on it forever — an outage that looks like a busy loop.

**Trade-off:** retrying in-process holds that one message's slot while it waits.
With a prefetch of 32 other messages keep flowing, and the budget is bounded
(roughly 3 seconds at the defaults). A larger system would use delayed retry
queues (a dead-letter exchange with a TTL per attempt) so the message is parked
on the broker rather than in memory. That is more moving parts than this
earns.

### 5. Raw SQL and asyncpg, not an ORM

The interesting persistence in this service is a conditional `UPDATE` that
implements optimistic locking, a `FOR UPDATE SKIP LOCKED` batch claim, and an
`ON CONFLICT DO NOTHING` deduplication insert. All three read better as SQL than
as ORM incantations, and there is no object graph to map — two tables and two
ledgers. The cost is hand-written row mapping, which is about forty lines.

Migrations are plain `.sql` files shipped as package data and applied on boot
behind an advisory lock, with a checksum recorded so an edited-after-the-fact
migration fails loudly. Applying on boot keeps "one command boots everything"
honest; a real deployment would run them as a separate, gated step, which is why
it is a config flag (`CP_MIGRATE_ON_START`) rather than hard-wired.

### 6. Domain entities separate from both rows and schemas

Three representations, on purpose:

- `domain/models.py` — frozen dataclasses. No Pydantic, no ORM. This is what the
  state machine reasons about, which is why the state-machine tests need no
  fixtures, no database and no HTTP client.
- `api/schemas.py` — Pydantic models. What the API *promises*. Keeping them
  separate means a refactor inside the domain cannot accidentally change the
  public contract, and server-owned fields (`status`, `version`, timestamps)
  cannot be set by a client just because they exist on the entity.
- `contracts/messages.py` — the wire schema, shared with the worker.

The cost is mapping functions. The benefit is that each can change without
dragging the others along.

### 7. RabbitMQ

The two behaviours the requirements ask for are things it does natively rather
than things the application has to build: **publisher confirms** give a publish
that the broker has actually acknowledged (without them, the relay would mark
rows published that the broker never received), and a **dead-letter exchange**
gives a poison message somewhere to go that is not "back on the queue". Its
management HTTP API also lets a reviewer inject raw messages by hand, which the
negative-scenario scripts use.

Kafka would be a better fit at much higher volume, but its ordering and
partitioning model is more machinery than a provisioning queue needs. Redis
Streams would be lighter, at the cost of hand-rolling the retry and dead-letter
logic that is being used here as a feature.

The broker is behind a two-method port (`publish`, `consume`) with an in-memory
implementation, so swapping it is a contained change — and so the control
plane's messaging *behaviour* can be tested without a broker at all.

### 8. One deployable image, two entry points

`python -m controlplane` and `python -m worker` ship in the same image from the
same `runtime` target. The worker imports `contracts` and `broker` and nothing
else from the control plane — no shared database, no HTTP calls. It could be
rewritten in another language and only the contract package would need porting.

The test image is a separate stage layered on top, so `pytest`, `ruff`, `mypy`
and `bandit` do not end up in the image that would run in production.

### 9. Timestamps built by hand

`datetime.isoformat()` cannot produce the required format: it emits six
fractional digits, drops the fractional part entirely when it happens to be
zero, and writes `+00:00` rather than `Z`. One function builds the shape
explicitly and refuses a naive datetime rather than publishing a timestamp of
unknown timezone.

`updated_at` is always stamped from the control plane's own clock, never from
`occurred_at` in the message. It means "when this service last changed the
row"; trusting a remote clock for it makes timestamps jump backwards the first
time a worker's clock drifts.

---

## Reproducing the negative scenarios

Three scripted demos, all runnable against the booted stack. Each prints what it
is doing and why.

```bash
make demo              # the full happy lifecycle
make demo-failure      # a deploy that fails, and recovering from it
make demo-redelivery   # duplicates, reordering and poison messages
make load-test         # the concurrency races, from real threads
```

### Failures: restart the worker with different arguments

Behaviour is fixed at process start — there is no runtime control channel — so a
scenario is a restart, which makes a reproduction a single command somebody can
paste.

```bash
# every task fails
WORKER_FAIL_RATE=1 docker compose up -d --force-recreate worker

# then create a tenant and watch it reach `failed`
curl -X POST http://localhost:8080/v1/tenants \
  -H 'content-type: application/json' \
  -d '{"slug":"doomed-tenant","name":"Doomed"}'

# a failed tenant can still be destroyed: failed -> destroying -> destroyed
curl -X DELETE http://localhost:8080/v1/tenants/$TENANT_ID

# back to normal
docker compose up -d --force-recreate worker
```

Every knob, as a CLI flag or a `WORKER_*` environment variable:

| Flag | Env | Effect |
|---|---|---|
| `--fail-rate` | `WORKER_FAIL_RATE` | Probability a task fails |
| `--min-delay-ms` / `--max-delay-ms` | `WORKER_MIN_DELAY_MS` / `WORKER_MAX_DELAY_MS` | Simulated provisioning duration |
| `--concurrency` | `WORKER_CONCURRENCY` | Tasks in flight at once (prefetch) |
| `--duplicate-rate` | `WORKER_DUPLICATE_RATE` | Publish every update twice |
| `--out-of-order-rate` | `WORKER_OUT_OF_ORDER_RATE` | Publish the terminal update *before* `in_progress` |
| `--drop-in-progress-rate` | `WORKER_DROP_IN_PROGRESS_RATE` | Never publish `in_progress` at all |
| `--seed` | `WORKER_SEED` | Make a run reproducible |

```bash
# duplicated and reordered deliveries; tenants must still converge, with
# exactly one version bump each
WORKER_DUPLICATE_RATE=1 WORKER_OUT_OF_ORDER_RATE=1 \
  docker compose up -d --force-recreate worker
```

`--seed` seeds a generator per `(seed, task_id)` rather than one shared stream.
With a shared stream, which task draws which number depends on scheduling, so a
seeded run is not actually reproducible once tasks are worked concurrently.

### Publishing straight onto the broker

[`scripts/publish_update.py`](scripts/publish_update.py) talks to RabbitMQ's own
management HTTP API — standard library only, nothing to install — and derives
the same deterministic `update_id` the worker would have used, so a replay is a
genuine replay.

```bash
TASK_ID=...; TENANT_ID=...

# replay an already-applied 'done' three times -> recognised as duplicates
python3 scripts/publish_update.py --task-id "$TASK_ID" --tenant-id "$TENANT_ID" \
    --status done --count 3

# a stale 'in_progress' after the task finished -> must not regress
python3 scripts/publish_update.py --task-id "$TASK_ID" --tenant-id "$TENANT_ID" \
    --status in_progress

# a 'failed' for a task that already succeeded -> terminal is final
python3 scripts/publish_update.py --task-id "$TASK_ID" --tenant-id "$TENANT_ID" \
    --status failed

# an update for a task that does not exist -> dead-lettered
python3 scripts/publish_update.py --unknown-task

# not even JSON -> dead-lettered, consumer keeps running
python3 scripts/publish_update.py --garbage

# an unsupported schema version -> refused, not guessed at
python3 scripts/publish_update.py --task-id "$TASK_ID" --tenant-id "$TENANT_ID" \
    --schema-version 99
```

The tenant's `version` must be unchanged after all of those. `make demo-redelivery`
runs the sequence and asserts it. Measured output:

```
version is still 2 -- five stray messages, zero mutations
dead-letter queue now holds 5 message(s) -- parked, not requeued
```

Inspect the dead-letter queue in the management UI at
<http://localhost:15672/#/queues/%2F/control-plane.task-updates.dlq>, or:

```bash
curl -su guest:guest \
  http://localhost:15672/api/queues/%2F/control-plane.task-updates.dlq | \
  python3 -c 'import json,sys; print(json.load(sys.stdin)["messages"])'
```

RabbitMQ's management plugin aggregates queue statistics on an interval
(5 seconds by default), so a count read immediately after publishing can be
stale. The demo script polls.

### Tenants survive a restart

```bash
make restart-api
curl -s http://localhost:8080/v1/tenants/$TENANT_ID   # same tenant, same version
```

An unpublished outbox event also survives: a control plane that commits a tenant
and dies before its relay runs leaves the row in place, and the next instance
publishes it. Both are tested in
[`tests/integration/test_persistence.py`](tests/integration/test_persistence.py).

---

## Testing

```bash
make test        # everything, in containers
make test-unit   # just the fast pure tests
```

341 tests, 93% line coverage, about 15 seconds.

| Suite | What it uses | What it covers |
|---|---|---|
| `tests/unit` | Nothing. No I/O at all. | Both state machines, exhaustively. Slug validation. Timestamp format. Idempotency-key derivation. Backoff curve. Cursor encoding. Topic matching. Worker CLI parsing and its per-task planning. |
| `tests/integration` | Real Postgres, in-memory broker | The HTTP contract. Concurrency races. Outbox commit ordering. Consumer idempotency, order tolerance and retry behaviour. The full lifecycle driven by the real worker code. Restart persistence. |
| `tests/e2e` | Real Postgres **and** real RabbitMQ, worker as a real subprocess | Topology declaration, publisher confirms, acknowledgement discipline, and two genuinely separate processes. |

Three deliberate choices:

**A real database, never a repository double.** Optimistic locking, the unique
slug index, `FOR UPDATE` row locks and `ON CONFLICT DO NOTHING` *are* the
correctness mechanisms here. A mock would assert that the mock was called.

**An in-memory broker for the integration suite.** The behaviours under
test — idempotency, order tolerance, retry budgets, dead-lettering — are about
what the control plane does with a message, not about AMQP. In-process makes
"deliver this twice", "deliver these backwards" and "make the next publish fail"
one line each, with no sleeps and nothing to flake. The real broker is covered
separately.

**No sleeps in the integration suite.** The relay and the consumer are switched
off, and the tests pump messages by hand:

```
relay.drain_once()  ->  worker.handle(task event)
                    ->  consumer.handle(progress update)
                    ->  repeat until nothing is in flight
```

So [`test_lifecycle.py`](tests/integration/test_lifecycle.py) drives the *real*
worker simulator — including its fault injection — through a complete tenant
lifecycle, deterministically. The end-to-end suite polls, because real processes
are genuinely asynchronous, but the polling is confined to one helper.

A few highlights worth reading:

- [`test_state_machines.py`](tests/unit/test_state_machines.py) — every tenant
  status × every mutation; all 16 pairs of task statuses; every
  (task type × outcome × tenant status) triple.
- [`test_concurrency.py`](tests/integration/test_concurrency.py) — 20 racing
  creates, 20 racing `PATCH`es, racing `PATCH`-vs-`DELETE`, and 20 concurrent
  deliveries of one update. All assert on the *distribution* of outcomes.
- [`test_outbox.py`](tests/integration/test_outbox.py) — asserts the broker has
  seen **nothing** when the handler returns, that a rollback after the tenant
  insert leaves no event, and that a broker outage leaves the event staged.

The end-to-end suite skips itself, with an explanation, if no broker is
reachable, or if another consumer is already attached to the queues and would
steal its messages.

---

## Quality gates

```bash
make verify
```

One command, six gates, in the order that fails fastest first:

| Gate | Tool |
|---|---|
| Formatter (checked, not applied) | `ruff format --check` |
| Linter | `ruff check` — pycodestyle, pyflakes, isort, bugbear, pyupgrade, flake8-bandit, flake8-async, pytest-style, naive-datetime guard |
| Static analysis | `mypy --strict` — zero errors across 38 files |
| Security (code) | `bandit` |
| Security (dependencies) | `pip-audit` |
| Tests + coverage | `pytest --cov --cov-fail-under=90` |

```bash
make fmt   # apply the formatter and the safe lint fixes
```

`ruff`'s `S` rules *are* bandit's checks, so they overlap on purpose: ruff
applies them with per-file scope, which keeps a suppression confined to the one
module where it was justified, while bandit runs over the whole tree as a second
opinion. `pip-audit` runs with `--skip-editable` so it does not try to look this
project up on PyPI, and without `--strict` — which would mean "fail if anything
was skipped", i.e. fail on our own package forever. It still exits non-zero on
any real vulnerability, which is what the gate is for. Every suppression in [`pyproject.toml`](pyproject.toml) carries the reason it
exists, and they are worth reading rather than taking on trust: the SQL-injection
warnings are scoped to the two repository modules whose queries interpolate only
module-level column constants, and the exception-naming rule is waived because
the exception classes are named after the published error codes
(`TenantNotFound` ↔ `tenant_not_found`) rather than carrying an `Error` suffix.

---

## Configuration

Everything is read from the environment. Nothing is read from a file that ships
in the image, and **no secret is in this repository**. The credentials in
`docker-compose.yml` and `.env.example` are throwaway local values for
containers reachable only from the compose network; a deployed environment
supplies these as environment variables from its own secret store. `.env` is
gitignored; only `.env.example` is tracked.

The stack boots with `make up` and no `.env` file. Copy `.env.example` only to
override something.

### Control plane (`CP_*`)

| Variable | Default | |
|---|---|---|
| `CP_DATABASE_URL` | `postgresql://controlplane:controlplane@localhost:5432/controlplane` | |
| `CP_BROKER_URL` | `amqp://guest:guest@localhost:5672/` | |
| `CP_HTTP_HOST` / `CP_HTTP_PORT` | `0.0.0.0` / `8080` | |
| `CP_LOG_LEVEL` / `CP_LOG_JSON` | `INFO` / `true` | `false` for a readable console renderer |
| `CP_MIGRATE_ON_START` | `true` | Apply migrations on boot |
| `CP_OUTBOX_POLL_INTERVAL_MS` | `250` | Relay poll interval (the commit nudge usually beats it) |
| `CP_OUTBOX_BATCH_SIZE` | `100` | Events per relay pass |
| `CP_CONSUMER_PREFETCH` | `32` | Progress updates in flight |
| `CP_CONSUMER_MAX_ATTEMPTS` | `5` | Retry budget before dead-lettering |
| `CP_CONSUMER_BACKOFF_BASE_MS` / `_MAX_MS` | `100` / `5000` | Backoff curve |
| `CP_DEFAULT_PAGE_SIZE` / `CP_MAX_PAGE_SIZE` | `25` / `200` | |
| `CP_DB_POOL_MIN_SIZE` / `_MAX_SIZE` | `2` / `16` | |

### Worker (`WORKER_*`)

See [the table above](#failures-restart-the-worker-with-different-arguments).
Every flag is also documented in `python -m worker --help`.

---

## Repository layout

```
src/
  contracts/            wire schema and topology names; depends on nothing
    messages.py           TaskDispatched, TaskProgress, timestamps, update_id
    topology.py           exchange, queue and routing-key names
  broker/               the Broker port and its implementations
    port.py               publish / consume, and the ACK|REJECT verdict
    rabbit.py             RabbitMQ: topology, publisher confirms, dead-lettering
    memory.py             in-process broker for the tests, with topic matching
    retry.py              exponential backoff with jitter; what counts as transient
  telemetry/            logging configuration and correlation ids
  controlplane/
    domain/
      state.py            BOTH STATE MACHINES, as pure functions
      models.py           entities and slug validation
      errors.py           the error codes, with their HTTP statuses
    repo/
      tenants.py          the conditional UPDATE that does optimistic locking
      tasks.py            guarded compare-and-swap on task status
      outbox.py           stage / claim / mark published
      idempotency.py      the update_id ledger
      pagination.py       keyset cursors
      db.py               pool and migration runner
    services/
      tenants.py          use cases; owns transactions; stages events
      task_updates.py     applies a progress update, idempotently
      tasks.py            read-only task queries
    messaging/
      relay.py            the outbox relay -- the only publisher
      consumer.py         inbound updates: parse, retry, ack or dead-letter
    api/                  routes, schemas, error handlers, health probes
    migrations/           plain .sql, shipped as package data
  worker/
    config.py             CLI arguments, each with an env-variable default
    simulator.py          consume a task, simulate the work, report back

tests/
  unit/                 no I/O; both state machines, exhaustively
  integration/          real Postgres, in-memory broker, no sleeps
  e2e/                  real broker, worker as a real subprocess

scripts/
  lifecycle_demo.sh     the happy path, narrated
  failure_demo.sh       --fail-rate=1, then recovery
  redelivery_demo.sh    duplicates, reordering, poison messages
  publish_update.py     publish straight onto the broker, by hand
  load_test.py          the concurrency races, from real OS threads
  quality_gates.sh      every gate, in one place
```

---

## Local development without containers

Everything above runs in containers, which is what the setup guide uses. To work
on the code with a local virtualenv:

```bash
make venv        # create .venv and install the project with dev extras
make deps-up     # start only Postgres and RabbitMQ
make dev-api     # the control plane, with autoreload
make dev-worker  WORKER_ARGS="--fail-rate=0.3"
make dev-test
make dev-verify
```

`make dev-test` needs a database; create `controlplane_test` alongside
`controlplane`, or point `CP_TEST_DATABASE_URL` wherever you like. The
end-to-end tests share a broker with `make up` in this mode, so they skip
themselves — with an explanation — while `control-plane` and `worker` are
running. `make test` is unaffected: its stack has its own broker.

---

## Known limitations

Things I decided were out of scope, and would want before calling this
production-ready:

- **No authentication or authorization.** Every caller can do everything.
- **No rate limiting or request quotas.**
- **No metrics or tracing.** Logs are structured and carry a request id, which is
  the hook for both, but there is no Prometheus endpoint and no OpenTelemetry
  spans.
- **Retry is in-process**, not via delayed retry queues. Discussed
  [above](#4-three-different-responses-to-three-different-failures).
- **The outbox is never pruned.** Published rows accumulate. A partial index
  keeps queries fast regardless, but a real deployment wants a retention job.
  The same goes for the idempotency ledger, which needs a retention window
  longer than the broker's maximum redelivery delay.
- **No dead-letter redrive.** Parked messages can be inspected and replayed
  through the management UI, but there is no tooling for it.
- **`name` is the only mutable tenant field.** The `PATCH` validator asks "was
  any mutable field provided?" rather than "is `name` set?", so adding a second
  one does not need it rewritten.
- **Migrations run on boot.** Convenient for a single-command boot; a real
  deployment gates them as a separate step. Already a config flag.
- **Single-region, single-database.** No sharding, no read replicas, no
  cross-region replication.
