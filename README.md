# PeggedStream

PeggedStream is an embeddable two-input interval join service. It accepts independently sequenced left and right records, keeps every version for evidence, emits stable match identities, retracts results affected by an amendment or delete, seals unmatched rows only after the opposite frontier proves the window closed, and persists input/output state for restart.

The implementation uses only the Go standard library. Production responsibilities are split across `ingest`, `temporal`, `join`, `frontier`, `publish`, and `replay`; `runtime` connects their durability boundaries and `server` exposes the product API.

## Run

```sh
go run ./cmd/peggedstream -data "$(pwd)/var" -listen 127.0.0.1:8086 -before 30 -after 30
```

`data` must be an absolute directory. The service writes checksum-framed `input.wal` and `outbox.wal` files and an atomic `checkpoint.json`.

## Migrating v1 snapshots

Production v1 snapshots are JSON documents with `"format": "peggedstream-v1"` (see `testdata/v1/representative.json`, regenerate with `go run ./cmd/v1fixture`). The current service migrates them into the same checksum-framed WAL/outbox/checkpoint format it writes natively, then reopens the materials unchanged in meaning.

Migrate with the standalone command (or the `peggedstream migrate` subcommand):

```sh
go run ./cmd/migrate -snapshot testdata/v1/representative.json -data "$(pwd)/var" -before 30 -after 30
# equivalently:
go run ./cmd/peggedstream migrate -snapshot testdata/v1/representative.json -data "$(pwd)/var"
```

The window/contract flags must match the configuration that produced the v1 outputs; the default contract is `bounded-v1` and the default window is ±30 inclusive, matching the server defaults. Migration prints a JSON report with the deterministic snapshot digest, counts, reconstructed outputs and per-output input provenance. Start the server on the same `-data` directory afterwards (or pass `-migrate-snapshot <v1.json>` to the server to migrate-then-serve in one process). A running service can also migrate over HTTP with the raw v1 document as the body:

```sh
curl -sS -X POST http://127.0.0.1:8086/v1/migrate -H 'content-type: application/json' --data-binary @testdata/v1/representative.json
curl -sS http://127.0.0.1:8086/v1/migration
```

Migration guarantees:

- **One active version per business identity.** Each v1 record (which carries no version number) is materialized as version 1 of its `side/source/partition/sequence` identity with a single active history entry; the migrated store then accepts normal version-2 amendments.
- **Original meaning preserved.** Records become current `command` WAL frames; `frontiers` map keys (`side/source/partition → position`) become generation-1 frontier registrations at the same positions; `cursors` (`consumer → last confirmed batch`) become the consumer's `ack_batch` at generation 1, so `poll?after=<cursor>` and `ack` keep their semantics and reopening the consumer name still fences the old generation.
- **Reconstructed outputs stay explainable.** The join engine replays the migrated records and frontier seals with the configured window/contract, so match/unmatched output IDs are the stable IDs derived from the exact versioned input refs. Evidence edges (`GET /v1/evidence?node=<output-id>` or `<record-ref>`) connect every reconstructed output to its pre-migration input sources; the migration report's `provenance` lists them too.
- **Interrupt-safe and idempotent.** A durable `migration.json` journal binds the data directory to one snapshot digest and records each completed boundary. Re-running the same migration resumes via WAL/outbox reconciliation and the ingest request/digest gate: outputs and batches are never duplicated, frontier registrations already recovered are adopted at the same position, and cursors are seeded monotonically. An interrupted append that leaves a torn final frame in `input.wal`/`outbox.wal` is truncated to the last valid frame on retry; a complete but checksum-invalid frame is reported as corruption and never silently dropped.
- **Explicit rejection of bad legacy data.** Malformed JSON, unknown format/trailing documents, unknown fields, missing join keys/source/partition, zero sequences, duplicate identities, partition sequence gaps, unparsable or ambiguous frontier keys, empty cursor names, and deleted records carrying payloads all fail migration with a wrapped `invalid peggedstream v1 snapshot` error before any target state is written. A directory that already contains a current-format store without a migration journal is refused (use an empty directory or retry the existing migration); a journal bound to a different snapshot digest is a conflict.

Run the migration and the native suite with `go test ./...` (the `PS02`-prefixed tests cover the fixture round trip, rejection table, idempotent retry, boundary interruption, torn-tail repair, HTTP migration and cursor preservation).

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

Run the native suite with `go test ./...`. The author package contains independent workload/oracle and controlled-defect evidence; it is intentionally absent from this production tree.
