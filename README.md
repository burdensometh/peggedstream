# PeggedStream

PeggedStream is an embeddable two-input interval join service. It accepts independently sequenced left and right records, keeps every version for evidence, emits stable match identities, retracts results affected by an amendment or delete, seals unmatched rows only after the opposite frontier proves the window closed, and persists input/output state for restart.

The implementation uses only the Go standard library. Production responsibilities are split across `ingest`, `temporal`, `join`, `frontier`, `publish`, and `replay`; `runtime` connects their durability boundaries and `server` exposes the product API.

## Run

```sh
go run ./cmd/peggedstream -data "$(pwd)/var" -listen 127.0.0.1:8086 -before 30 -after 30 -grace 5s
```

`data` must be an absolute directory. The service writes checksum-framed `input.wal` and `outbox.wal` files and an atomic `checkpoint.json`.

`-grace` sets the post-seal late-peer allowance in processing time. It accepts either a Go duration (`5s`, `250ms`) or a raw integer number of clock nanoseconds (`5000000000`); `-grace-period` is an alias. The same value can be supplied as `runtime.Config.Grace` (nanoseconds), `runtime.Config.GraceDuration`, or `domain.Window.Grace`.

## API flow

Register both input partitions before advancing their frontiers:

```sh
curl -sS -X POST http://127.0.0.1:8086/v1/frontiers -H 'content-type: application/json' -d '{"action":"register","side":"left","source":"orders","partition":"p0","generation":1,"position":0}'
curl -sS -X POST http://127.0.0.1:8086/v1/frontiers -H 'content-type: application/json' -d '{"action":"register","side":"right","source":"payments","partition":"p0","generation":1,"position":0}'
```

Send independently sequenced records. A later version uses the same record identity and the next version number; `delete` carries no payload.

```sh
curl -sS -X POST http://127.0.0.1:8086/v1/records -H 'content-type: application/json' -d '{"request_id":"order-1-v1","kind":"upsert","id":{"side":"left","source":"orders","partition":"p0","sequence":1},"key":"acct-7","event_time":100,"version":1,"payload":{"order":"o-1"}}'
curl -sS -X POST http://127.0.0.1:8086/v1/records -H 'content-type: application/json' -d '{"request_id":"payment-1-v1","kind":"upsert","id":{"side":"right","source":"payments","partition":"p0","sequence":1},"key":"acct-7","event_time":108,"version":1,"payload":{"payment":"p-1"}}'
```

Consumers are generation-fenced. Opening the same name again invalidates the older generation.

```sh
curl -sS -X POST http://127.0.0.1:8086/v1/consumers/open -H 'content-type: application/json' -d '{"name":"settlement"}'
curl -sS 'http://127.0.0.1:8086/v1/consumers/settlement/poll?generation=1&after=0&limit=100'
curl -i -X POST http://127.0.0.1:8086/v1/consumers/settlement/ack -H 'content-type: application/json' -d '{"generation":1,"batch":1}'
```

Advance the opposite frontier beyond a record's window to seal an unmatched output. `idle` temporarily removes a partition from the minimum only until its lease expires; generation handoff fences the old owner.

Create a checkpoint with `POST /v1/checkpoints`. `GET /v1/outputs` shows active outputs and retractions, while `GET /v1/evidence?node=<record-ref-or-output-id>` returns adjacent input/output proof edges.

## Late peers and the seal grace period

Sealing is frontier-driven and can publish an `unmatched` before the opposite record arrives. Each sealed unmatched carries an absolute `grace_deadline` (the seal processing instant plus the configured grace). When the missing peer later arrives and its window actually contains the sealed row:

- **Inside the grace deadline** — the late input revokes the published unmatched: the late ingest's single durable batch contains the `retract` of the unmatched first and the real `match` immediately after it. The unmatched leaves the active set; the retraction and match keep stable, versioned identities.
- **After the grace deadline** — the sealed conclusion is kept (the unmatched stays active and no match/retraction is emitted for that pair). The refusal is recorded as a `Rejection` with a stable ID, reason `grace-period-expired`, the late record ref, the sealed output ID, and the original deadline. Query it with `GET /v1/rejections` (optional `?reason=` and `?node=` filters; `GET /v1/late-rejections` is an alias) or `Runtime.Rejections()`. The rejection also appears in the evidence graph as `late-rejected` / `grace-rejected` edges.

Idempotency and durability:

- A repeated command with the same `request_id`/digest is a gate duplicate and produces no batch or state effect; a re-delivery of the same record version is rejected by the version gate.
- Retraction, match, and rejection identities are deterministic, so WAL replay and outbox reconciliation never produce a second effect; rejection records are de-duplicated by stable ID and persist in the join checkpoint section.
- Once a row is matched (or its unmatched is revoked by a late match), it is no longer in the pending set, so advancing either frontier never seals it again.
- The grace deadline is stored on the sealed output and checkpointed. Reopening restores that exact instant; WAL-only recovery recomputes it from the original seal frame timestamp. A restart never extends or resets the deadline.

## Correctness model

- A request ID is permanently bound to one command digest.
- First-seen partition sequences are contiguous; amendments advance a record version by exactly one.
- Join keys and event times are immutable across versions.
- Match identity includes both input identities and versions, never enumeration order.
- Amendment output is one durable batch containing retractions before replacements.
- A late peer inside the seal grace window revokes the unmatched and emits the real match in that same batch; past the deadline the seal stands and a queryable `grace-period-expired` rejection is recorded. Grace deadlines are persisted absolute instants and survive restart unchanged.
- WAL and outbox frames carry length and SHA-256; a torn or corrupt tail is rejected.
- Checkpoint recovery replays only the uncovered WAL tail and reconciles already durable output IDs.

Run the native suite with `go test ./...`. The author package contains independent workload/oracle and controlled-defect evidence; it is intentionally absent from this production tree.
