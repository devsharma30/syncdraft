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

## Prerequisites

| Tool   | Min version | Check                  |
|--------|-------------|------------------------|
| Go     | 1.22+       | `go version`           |
| Node   | 18+         | `node --version`       |
| npm    | 9+          | `npm --version`        |
| Docker | (optional)  | `docker --version`     |

Docker is only needed if you want to run the **Mongo backend** instead of the default file-store, or regenerate protobuf bindings via the `buf` plugin image. Generated protobuf files are checked in — you don't need `buf` to build.

If Go isn't installed: `brew install go` (macOS) or see [go.dev/dl](https://go.dev/dl/).

---

## Quickstart — one-shot smoke test

Verifies the whole stack (server + 2 WS clients converge byte-for-byte) without opening a browser:

```bash
cd ~/projects/syncdraft
npm install                    # one-time: root deps for the e2e runner
cd client && npm install && cd ..   # one-time: client deps
make smoke
```

**Expected output:**

```
[e2e] connecting to ws://localhost:8080/ws doc=e2e-...
[e2e] A.materialize() = "WorldHello"
[e2e] B.materialize() = "WorldHello"
[e2e] OBS (server snapshot) = "WorldHello"
[e2e] PASS: A, B, and server all converged to "WorldHello"
```

If you see `PASS`, the build is healthy.

---

## Run it locally — two browser tabs

You'll open two terminals. Server in one, client dev server in the other.

### Terminal 1 — start the Go server

```bash
cd ~/projects/syncdraft/server
go run ./cmd/syncdraft
```

You should see:
```
syncdraft: listening on :8080  store=file  data=./data
```

The server writes snapshots and op-logs under `./data/` (created automatically). No external services required.

### Terminal 2 — start the React dev server

```bash
cd ~/projects/syncdraft/client
npm run dev
```

Vite prints a URL, usually `http://localhost:5173/`.

### Open two tabs and collaborate

1. Open `http://localhost:5173/#mydoc` in tab 1.
2. Open the **same URL** in tab 2 (the `#mydoc` fragment selects the document — change it for a different doc).
3. Type in either tab. The other tab updates in real time.
4. Refresh either tab — the document persists (loaded from `./data/mydoc.snapshot.json` and replayed from `./data/mydoc.oplog.jsonl`).

Stop both processes with `Ctrl-C` when done. The server flushes its snapshot on graceful shutdown.

---

## Tests

```bash
make test          # all unit tests (Go + TS)
make test-go       # Go unit tests only (no external deps — uses file store)
make test-ts       # TypeScript unit tests only (Vitest)
make e2e           # 2-client convergence E2E (server must already be running)
make smoke         # boots server in background, runs e2e, tears down
```

**What each layer asserts:**

| Layer | Where | What |
|---|---|---|
| Go unit | `server/internal/crdt/rga_test.go` | Convergence under 100 random op permutations, concurrent inserts at same parent and at non-root parents, out-of-order delivery, idempotence, snapshot round-trip |
| Go unit | `server/internal/hub/hub_test.go` | Join sends snapshot; broadcast skips sender; leave stops fan-out; room reuse across joins |
| Go unit | `server/internal/store/file_test.go` | File-store round-trip, append-seq cache correctness |
| TS unit | `client/src/crdt/rga.test.ts` | Same convergence cases as Go (ported) |
| TS unit | `client/src/net/ws.test.ts` | Wire-protocol encode/decode round-trip |
| E2E | `scripts/e2e.mts` | Two real WS clients with their own RGAs + an observer; asserts `A.materialize() === B.materialize() === server snapshot` |

Coverage targets: ≥80% on `server/internal/crdt` and `client/src/crdt`. Other packages best-effort.

---

## Switching to MongoDB (optional)

The default storage backend is a JSON file store at `./data/`. To use Mongo instead:

```bash
# 1. start mongo (Docker required; needs Docker Hub reachable)
docker compose up -d mongo

# 2. run the server with the mongo backend
SYNCDRAFT_STORE=mongo go run ./server/cmd/syncdraft
```

The `Store` interface in [`server/internal/store/store.go`](server/internal/store/store.go) keeps the persistence backend swappable; both `MongoStore` and `FileStore` satisfy it.

---

## Configuration

| Env var | Default | Purpose |
|---|---|---|
| `SYNCDRAFT_ADDR` | `:8080` | HTTP+WS bind address |
| `SYNCDRAFT_STORE` | `file` | `file` or `mongo` |
| `SYNCDRAFT_DATA_DIR` | `./data` | File-store root (only when `STORE=file`) |
| `MONGO_URI` | `mongodb://localhost:27017` | Mongo connection URI |
| `SYNCDRAFT_ALLOWED_ORIGINS` | `localhost:*,127.0.0.1:*,[::1]:*` | Comma-separated WS Origin patterns. Set to your real hostname before exposing the server beyond localhost. |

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

## Regenerating protobuf bindings

Generated files are committed, so you only need this if you edit `proto/sync.proto`.

```bash
buf generate proto       # writes server/gen/sync.pb.go and client/src/gen/sync_pb.ts
```

If you don't have `buf`:
```bash
go install github.com/bufbuild/buf/cmd/buf@v1.70.0
```
This route bypasses Docker Hub and Homebrew, useful behind corporate networks.

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `bind: address already in use` on server start | Stale server still running on `:8080` | `lsof -ti:8080 \| xargs -r kill -9`, then retry |
| `make smoke` says `ECONNREFUSED` | Server didn't come up in time (slow first compile) | Wait a few seconds longer, or run `make server` first then `make e2e` in another shell |
| `npm run dev` says `EADDRINUSE: 5173` | Old vite still running | `lsof -ti:5173 \| xargs -r kill -9` |
| Client tab shows `status: reconnecting` | Server crashed or was restarted | Wait — client backs off and retries up to 5 s |
| `mongo connect: ...` on `SYNCDRAFT_STORE=mongo` | Mongo container not running | `docker compose up -d mongo`, or use the file store |
| Server logs `origin not allowed` | Browser tab on a non-localhost host | Set `SYNCDRAFT_ALLOWED_ORIGINS=your.host` before starting the server |
| `buf: command not found` | `buf` not installed | `go install github.com/bufbuild/buf/cmd/buf@v1.70.0` (or skip — generated files are checked in) |
| Want to wipe state and start over | File-store data accumulates in `./data/` | `rm -rf server/data` (default location is relative to where you ran the server) |

**Kill everything cleanly:**
```bash
lsof -ti:8080,5173 | xargs -r kill -9
```

---

## Known gaps (intentional)

- **No auth** — anyone with the URL edits. Out of scope; see spec.
- **No GC** — tombstones grow with delete count; periodic snapshots compact text but not metadata.
- **Single server** — hub holds rooms in memory. Horizontal scale would need Redis pub/sub. Out of scope.
- **No room eviction** — every unique `docID` allocates a permanent goroutine + RGA. Server reads `SYNCDRAFT_ALLOWED_ORIGINS` (default localhost only) and caps per-frame WS read at 64 KiB and `InsertOp.ch` at 64 bytes to limit damage from misuse, but a determined attacker can still exhaust memory by enumerating doc IDs. Real defense needs LRU eviction.
- **Persist-then-broadcast ordering** — the hub applies an op to the in-memory RGA before the store append succeeds. A store failure logs the error but the RGA is already mutated; the broadcast is then suppressed by the error path, so peers eventually diverge from the server. Acceptable trade-off for a portfolio demo; documented for honesty.
- **Interleaving on backward-typed runs** — pure RGA exhibits one anomaly here (Kleppmann *"Art of the Fugue"*, 2023). Acceptable for portfolio; would migrate to Fugue or YATA in a real product.

---

## License

MIT. See [`LICENSE`](LICENSE).
