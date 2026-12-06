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

## Pausing publication and changing the join window

`POST /v1/admin/pause` quiesces the apply pipeline: record and frontier commands are rejected with 409 until `POST /v1/admin/resume`. While paused, `POST /v1/admin/window` replaces the join window at a determined input position — the WAL offset of the change, returned as `effective_offset` and shown with the current window by `GET /v1/admin/status`.

- Results sealed before the change (frontier-sealed unmatched outputs) keep their old-rule interpretation and are never re-evaluated.
- Every unsealed record moves to the new window. Tentative matches it invalidates are retracted, and the retractions and replacement matches commit as one consumer batch.
- If the new window would match a sealed record against history that is no longer negotiable, the whole switch is rejected; the previous window, results, and watermarks are preserved.
- The effective position is restored on reopen. Late arrivals and WAL replays cannot publish the same record twice under both rule sets: match identity is window-independent, and recovery reconciles recomputed outputs against the durable outbox.

## Correctness model

- A request ID is permanently bound to one command digest.
- First-seen partition sequences are contiguous; amendments advance a record version by exactly one.
- Join keys and event times are immutable across versions.
- Match identity includes both input identities and versions, never enumeration order.
- Amendment output is one durable batch containing retractions before replacements.
- A window change is one durable batch containing retractions before replacements and reseals.
- WAL and outbox frames carry length and SHA-256; a torn or corrupt tail is rejected.
- Checkpoint recovery replays only the uncovered WAL tail and reconciles already durable output IDs.

Run the native suite with `go test ./...`. The author package contains independent workload/oracle and controlled-defect evidence; it is intentionally absent from this production tree.
