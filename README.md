# PeggedStream

PeggedStream is an embeddable two-input interval join service. It accepts independently sequenced left and right records, keeps every version for evidence, emits stable match identities, retracts results affected by an amendment or delete, seals unmatched rows only after the opposite frontier proves the window closed, and persists input/output state for restart.

The implementation uses only the Go standard library. Production responsibilities are split across `ingest`, `temporal`, `join`, `frontier`, `publish`, and `replay`; `runtime` connects their durability boundaries and `server` exposes the product API.

## Run

```sh
go run ./cmd/peggedstream -data "$(pwd)/var" -listen 127.0.0.1:8086 -before 30 -after 30
```

`data` must be an absolute directory. The service writes checksum-framed `input.wal` and `outbox.wal` files and an atomic `checkpoint.json`.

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

## Correctness model

- A request ID is permanently bound to one command digest.
- First-seen partition sequences are contiguous; amendments advance a record version by exactly one.
- Join keys and event times are immutable across versions.
- Match identity includes both input identities and versions, never enumeration order.
- Amendment output is one durable batch containing retractions before replacements.
- WAL and outbox frames carry length and SHA-256; a torn or corrupt tail is rejected.
- Checkpoint recovery replays only the uncovered WAL tail and reconciles already durable output IDs.

### Hot-key candidate lookup

Per `(side, key)` the temporal index keeps an ordered, deterministic treap over
the *active, non-deleted* records keyed by `(event time, record id)`. A window
probe therefore walks only the matching time slice — `O(log n + hits)` — rather
than scanning the key's entire history, so a single heavily reused key spanning
a long time range no longer slows every input on that key. Only the live
version of a record is present; amendments, deletes and re-inserts maintain the
slot as its status transitions, while payload-only amendments touch no tree
state. Tree priorities are derived by FNV-1a from the entry (no RNG), so the
structure rebuilds identically after a checkpoint reopen. The probe index is
never serialized: checkpoints keep the same `histories` format and reconstruct
the trees on restore, preserving candidate ordering, window endpoint
inclusivity, active-version semantics and stable output identities.

Run the native suite with `go test ./...`. The author package contains independent workload/oracle and controlled-defect evidence; it is intentionally absent from this production tree.
