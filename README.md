# SyncDraft

Real-time collaborative text editor with character-level concurrent edits, built on a hand-rolled **RGA** (Replicated Growable Array) sequence CRDT — implemented identically in Go and TypeScript so both ends merge deterministically.

**Stack:** Go server, React + TypeScript client, Protocol Buffers over WebSocket, MongoDB-or-file persistence.

```
 Browser A ◄──── protobuf binary frames over WS ────► Go server ──► Mongo / file store
 Browser B ◄────────────────────────────────────────► (RGA + hub + persistence)
```

---

## Why RGA, not LWW

Last-Write-Wins (LWW) is a *set* CRDT — fine for unordered membership, broken for sequences: two users typing into the same line at the same instant lose one of their characters because LWW has no notion of "between these two characters." Real-time editors use **sequence CRDTs** like RGA, Yjs/YATA, Logoot, or Treedoc.

This project hand-rolls RGA so the merge logic is honest and explainable. Each character is a node `{id: (lamport, site), parent: id, ch, tombstone}`. Concurrent inserts after the same parent are ordered by **(lamport DESC, site DESC)** — the canonical rule. See [`docs/specs/2026-06-15-syncdraft-design.md`](docs/specs/2026-06-15-syncdraft-design.md) for the full algorithm.

---

## Run it

**Prereqs:** Go 1.22+, Node 18+. (Mongo and protoc are optional — see below.)

```bash
# 1. one-time setup
npm install                                # installs root deps (e2e runner)
cd client && npm install && cd ..          # installs client deps

# 2. start the server (file-backed store, no external deps)
cd server && go run ./cmd/syncdraft &
cd ..

# 3. start the client dev server
cd client && npm run dev
# open http://localhost:5173 in two browser tabs — both will sync live
```

URL fragment selects the document: `http://localhost:5173/#mydoc` opens doc `mydoc`. Two tabs at the same fragment collaborate.

### Tests

```bash
make test                # all unit tests (Go + TS)
make e2e                 # 2-client convergence E2E (server must be running)
make smoke               # boots server in bg, runs e2e, tears down
```

### Switching to MongoDB

The default storage backend is a simple JSON file store at `./data/`. To use Mongo:

```bash
docker compose up -d mongo               # if Docker Hub is reachable
SYNCDRAFT_STORE=mongo go run ./server/cmd/syncdraft
```

The `Store` interface in `server/internal/store/store.go` keeps the persistence backend swappable; both `MongoStore` and `FileStore` satisfy it.

### Regenerating protobuf bindings

```bash
buf generate proto       # writes server/gen/sync.pb.go and client/src/gen/sync_pb.ts
```

If you don't have `buf`: `go install github.com/bufbuild/buf/cmd/buf@v1.70.0` (bypasses Docker Hub / Homebrew constraints). Generated files are committed, so contributors don't need `buf` to build.

---

## Architecture in one screen

```
proto/sync.proto                  ← single source of truth for the wire format
├── server/
│   ├── cmd/syncdraft/main.go     ← HTTP+WS bind, store selection, signal handling
│   └── internal/
│       ├── crdt/rga.go           ← RGA: ID, Apply, Materialize, Snapshot, Load
│       ├── hub/hub.go            ← per-doc goroutine: rooms, fan-out, snapshot policy
│       └── store/
│           ├── store.go          ← Store interface
│           ├── mongo.go          ← MongoDB backend (production)
│           └── file.go           ← JSON file backend (default for local dev)
└── client/src/
    ├── crdt/rga.ts               ← TS mirror of Go RGA (same tiebreaker, same shape)
    ├── net/ws.ts                 ← protobuf-framed WS, exponential reconnect
    └── components/Editor.tsx     ← textarea + 30 ms debounce + caret-id anchoring
```

**Key data flow:**
1. Client opens WS → sends `ClientHello{doc_id}`.
2. Server replies `Snapshot{text, lamport}`.
3. Local edit → diff against last seen text → emit Insert/Delete ops → debounce 30 ms → send.
4. Server applies op, appends to oplog, broadcasts to siblings (skipping sender).
5. Receiving client applies op, re-renders, restores caret using a left-anchor character ID (cursor doesn't jump on remote edits to its left).

---

## Testing

| Layer | Where | What |
|---|---|---|
| Go unit | `server/internal/crdt/rga_test.go` | Convergence under 100 random op permutations, concurrent inserts at same parent, out-of-order delivery, idempotence, snapshot round-trip |
| Go unit | `server/internal/hub/hub_test.go` | Join sends snapshot; broadcast skips sender; leave stops fan-out; room reuse across joins |
| Go unit | `server/internal/store/{file,store}_test.go` | File-store round-trip; Mongo store skipped if Mongo unreachable |
| TS unit | `client/src/crdt/rga.test.ts` | Same convergence cases as Go (ported) |
| TS unit | `client/src/net/ws.test.ts` | Wire-protocol round-trip (encode/decode) |
| E2E | `scripts/e2e.mts` | 2 Node WS clients, interleaved typing, observer reads server snapshot |

Coverage targets: ≥80% on `server/internal/crdt` and `client/src/crdt`. Other packages best-effort.

---

## Known gaps (intentional)

- **No auth** — anyone with the URL edits. Out of scope; see spec.
- **No GC** — tombstones grow with delete count; periodic snapshots compact text but not metadata.
- **Single server** — hub holds rooms in memory. Horizontal scale would need Redis pub/sub. Out of scope.
- **No room eviction** — every unique `docID` allocates a permanent goroutine + RGA. Server reads `SYNCDRAFT_ALLOWED_ORIGINS` (default localhost only) and caps per-frame WS read at 64 KiB and `InsertOp.ch` at 64 bytes to limit damage from misuse, but a determined attacker can still exhaust memory by enumerating doc IDs. Real defense needs LRU eviction.
- **Persist-then-broadcast ordering** — the hub applies an op to the in-memory RGA before the store append succeeds. A store failure logs the error but the RGA is already mutated; the broadcast is then suppressed by the error path, so peers eventually diverge from the server. Acceptable trade-off for a portfolio demo; documented for honesty.
- **Interleaving on backward-typed runs** — pure RGA exhibits one anomaly here (Kleppmann *"Art of the Fugue"*, 2023). Acceptable for portfolio; would migrate to Fugue or YATA in a real product.

### Configuration

| Env var | Default | Purpose |
|---|---|---|
| `SYNCDRAFT_ADDR` | `:8080` | HTTP+WS bind address |
| `SYNCDRAFT_STORE` | `file` | `file` or `mongo` |
| `SYNCDRAFT_DATA_DIR` | `./data` | File-store root (only when `STORE=file`) |
| `MONGO_URI` | `mongodb://localhost:27017` | Mongo connection URI |
| `SYNCDRAFT_ALLOWED_ORIGINS` | `localhost:*,127.0.0.1:*,[::1]:*` | comma-separated WS Origin patterns; set to a real hostname before exposing the server beyond localhost |

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `mongo connect: ...` on `SYNCDRAFT_STORE=mongo` | Mongo not reachable | `docker compose up -d mongo` or stick with the file store |
| `npm run e2e` says ECONNREFUSED | Server not running | `make server` in another shell first, or `make smoke` |
| `buf generate` fails to resolve plugins | Network blocked | Generated files are checked in; you don't need to regen unless `proto/sync.proto` changes |
| Browser tab shows `status: reconnecting` | Server crashed or restarted | Client backs off and retries up to 5 s |

---

## License

MIT. See `LICENSE`.
