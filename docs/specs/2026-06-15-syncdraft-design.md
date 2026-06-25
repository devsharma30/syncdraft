# SyncDraft — Design Spec

**Date:** 2026-06-15
**Status:** Approved (autonomous build)
**One-line goal:** Two browsers open the same document URL, type concurrently, both converge to the same text — no character lost.

---

## 1. Scope

**In scope**
- Single-document, in-memory + Mongo-persisted, WebSocket-broadcast collaborative editor.
- Hand-rolled **RGA** sequence CRDT in Go and a mirrored implementation in TypeScript (both ends apply ops; neither trusts the other to merge).
- Protocol Buffers wire format. MongoDB for snapshot + op log. Docker Compose for local run.
- Tests at every layer (Go unit, TS unit, E2E convergence). README, AGENTS.md, RESUME bullet doc.

**Out of scope (explicit)**
Auth, presence cursors, undo/redo, rich text, multi-document support, offline mode, deploy infra, CI/CD. Each is a real follow-up; folded in here would bloat past internship-demo size.

**Success criteria — all must pass**
1. `docker compose up -d mongo && go test ./... && npm test` → all green.
2. `npm run e2e` → 2-client convergence script asserts identical final document after interleaved typing.
3. Manual smoke: two browser tabs at `localhost:5173` typing into the same doc converge live.

---

## 2. Architecture

```
 ┌─────────────┐                                ┌──────────────────────────┐
 │ Browser A   │ ◄── protobuf over WebSocket ──►│ Go server                │
 │ React + TS  │                                │  ┌────────────────────┐  │
 │ RGA (TS)    │                                │  │ Hub (rooms+fanout) │  │
 │ Debounce    │                                │  ├────────────────────┤  │
 └─────────────┘                                │  │ RGA (Go)           │  │
                                                │  ├────────────────────┤  │
 ┌─────────────┐                                │  │ Store (snap+oplog) │  │
 │ Browser B   │ ◄────────────────────────────► │  └────────────────────┘  │
 └─────────────┘                                └────────────┬─────────────┘
                                                             │
                                                       ┌─────▼─────┐
                                                       │  MongoDB  │
                                                       └───────────┘
```

### Components (single-purpose each)

| Unit | Responsibility | Interface (sketch) |
|---|---|---|
| `proto/sync.proto` | Wire schema | `Op{Insert,Delete}`, `Snapshot`, `ClientHello`, `ServerFrame` |
| `server/internal/crdt` | RGA logic, deterministic merge | `Apply(op) error`, `Snapshot() []byte`, `Load([]byte) error`, `Materialize() string` |
| `server/internal/hub` | Room registry, fan-out, lifecycle | `Join(docID, conn)`, `Broadcast(docID, op, exceptConn)` |
| `server/internal/store` | Mongo persistence (snapshot + op log) | `LoadDoc(id)`, `AppendOp(id, op)`, `WriteSnapshot(id, snap, lamport)` |
| `server/cmd/syncdraft` | HTTP+WS bind, DI wiring | `main()` |
| `client/src/crdt/rga.ts` | TS mirror of Go RGA | same shape |
| `client/src/net/ws.ts` | Protobuf-framed WS, reconnect | `send(op)`, `onOp(handler)` |
| `client/src/components/Editor.tsx` | Textarea + debounce + diff→ops | React component |

**Why split this way:** each unit has one job and is unit-testable in isolation. RGA duplicated in Go and TS *deliberately* — wire format is ops, both ends merge.

---

## 3. RGA — algorithm details

Each character is a node:
```
Node {
  id:       (lamport: uint64, site: string)
  parentID: (lamport, site)              // immediate visible predecessor at insert time, or ROOT
  ch:       string                        // single grapheme
  tombstone: bool
}
```

**Insert(parentID, ch):**
1. Allocate `id = (localLamport+1, siteID)`; bump localLamport.
2. Find parent in node map (or ROOT).
3. Walk parent's children list right-to-left; insert before the first sibling whose `id < newID`. (Sibling order: lamport DESC, site DESC.)
4. Emit op `{insert, id, parentID, ch}`.

**Delete(targetID):** mark `tombstone=true`. Emit `{delete, targetID}`.

**Apply remote op:**
- On Insert: if parent unknown → buffer in `pending[parentID]`. Otherwise insert per sibling rule. After applying, drain `pending[newID]` recursively.
- On Delete: if target unknown → buffer in `pending[targetID]`. Otherwise mark tombstone.
- On every received op: `localLamport = max(localLamport, op.id.lamport) + 1`.

**Materialize:** in-order tree walk, skip tombstones, concat `ch`.

**Determinism guarantees:**
- Same set of ops + same tiebreaker → identical materialization at every site.
- Tiebreaker `(lamport DESC, site DESC)` is canonical (Sypytkowski reference, Yjs/Automerge convergent).
- Causal delivery satisfied because the **server orders ops in an append-only log and broadcasts in that order**; clients buffer-by-parent only as a defensive measure (handles WS reconnect catch-up).

**GC:** none. Tombstones kept forever; periodic snapshot is the practical compaction. (Causal-stability GC is out of scope.)

---

## 4. Wire protocol

`proto/sync.proto`:
```proto
syntax = "proto3";
package syncdraft.v1;
option go_package = "github.com/devsharma30/syncdraft/server/gen/syncdraftv1;syncdraftv1";

message OpID {
  uint64 lamport = 1;
  string site    = 2;
}

message InsertOp {
  OpID   id     = 1;
  OpID   parent = 2;   // zero-valued OpID means ROOT
  string ch     = 3;   // single grapheme
}

message DeleteOp {
  OpID target = 1;
}

message Op {
  string doc_id = 1;
  oneof kind {
    InsertOp insert = 2;
    DeleteOp delete = 3;
  }
}

message Snapshot {
  string doc_id    = 1;
  bytes  rga_state = 2;   // gob-encoded server RGA, opaque to client
  string text      = 3;   // materialized text, what the client renders initially
  uint64 lamport   = 4;
}

message ClientHello {
  string doc_id         = 1;
  uint64 known_lamport  = 2;
}

message ClientFrame {
  oneof kind {
    ClientHello hello = 1;
    Op          op    = 2;
  }
}

message ServerFrame {
  oneof kind {
    Snapshot snapshot = 1;
    Op       op       = 2;
  }
}
```

**Framing:** one protobuf message per binary WebSocket frame. No length prefix (WS frames already.) `ws.binaryType = "arraybuffer"`.

**Connection flow:**
```
Client → ClientFrame{ ClientHello{doc_id, known_lamport=0} }
Server → ServerFrame{ Snapshot{ rga_state, text, lamport } }
... bidirectional ServerFrame{Op} / ClientFrame{Op} stream ...
```

**Toolchain (pinned):**
- `google.golang.org/protobuf` (Go runtime), `protoc-gen-go v1.36.11`
- `@bufbuild/protobuf v2.12.0` (TS runtime + `protoc-gen-es`)
- `buf v1.70.0` orchestrator, run via `bufbuild/buf:1.70.0` Docker image
- `buf generate proto` regenerates `server/gen/` and `client/src/gen/` deterministically
- Generated files committed; contributors don't need protoc/buf/Go-plugins on PATH

---

## 5. Storage (MongoDB)

Two collections per database `syncdraft`:

**`snapshots`** — one doc per editor document
```json
{ "_id": "doc-abc", "rga_state": <bson binary>, "text": "...", "lamport": 4231, "updated_at": <ts> }
```
Written every N ops or on graceful shutdown.

**`oplog`** — append-only
```json
{ "doc_id": "doc-abc", "seq": <auto-incr>, "lamport": <op.id.lamport>, "site": "<op.id.site>", "op": <bson binary of proto.Op> }
```
Index: `{ doc_id: 1, seq: 1 }`. On startup the server `LoadDoc(id)` reads the latest snapshot then replays oplog entries with `seq > snapshot.seq` to reconstruct.

**Server boot per doc:** snapshot → load RGA → replay oplog → ready.
**Server runtime per op:** apply to RGA → append to oplog → broadcast.
**Snapshot policy:** every 200 ops or 30s, whichever first; coarse, fine for portfolio.

---

## 6. Client (React)

`client/src/components/Editor.tsx`:
- Controlled `<textarea>` with local state mirror.
- On `onChange`: compute diff against previous local mirror → emit Insert/Delete ops via `rga.localInsert` / `rga.localDelete` → push to ws.
- **Debounce 30 ms** on the diff-computation step to coalesce rapid keystrokes into batched ops (prevents flooding ws when user types fast). 30ms is small enough not to feel laggy locally; collaborator updates are not debounced.
- On remote op via `ws.onOp`: apply to local RGA, re-materialize, update textarea while preserving caret position (caret tracked by character-id, not numeric index, so concurrent edits to the left don't jump the cursor).

`client/src/crdt/rga.ts` mirrors the Go RGA exactly. Same tiebreaker direction, same materialization order.

`client/src/net/ws.ts`:
- `connect(docID)` → opens WS, sends `ClientHello`, awaits Snapshot.
- Reconnect with exponential backoff (max 5s) on disconnect; replays missed by sending a fresh ClientHello with `known_lamport = highestSeen`.

---

## 7. Testing

| Layer | File | What it asserts |
|---|---|---|
| Go unit | `server/internal/crdt/rga_test.go` | Convergence under 100 random op-permutations; insert at head/tail/middle; delete; tombstone preservation; Lamport advance |
| Go unit | `server/internal/hub/hub_test.go` | Join/leave; broadcast fans out to all rooms-mates except sender; close on disconnect |
| Go unit | `server/internal/store/store_test.go` | Round-trip snapshot; oplog append + range scan; doc reconstruction |
| TS unit | `client/src/crdt/rga.test.ts` | Same convergence cases as Go (ported); also a Go↔TS interop test using shared op fixtures |
| TS unit | `client/src/net/ws.test.ts` | Mocked WebSocket; protobuf encode/decode round-trip |
| E2E | `scripts/e2e.mjs` | Spawns Node WS clients × 2, runs scripted interleaved insert/delete, asserts identical final materialization |
| Manual smoke | (in README) | Two browser tabs, real typing |

**Mongo in tests:** real Mongo via `docker compose up -d mongo` before `go test`. No mocks. (Per CLAUDE.md anti-mock posture.)

**Test budget:** ≥ 80% line coverage on `server/internal/crdt` and `client/src/crdt/rga.ts`. Other packages best-effort.

---

## 8. Build & run (developer experience)

```bash
# one-time
git clone … && cd syncdraft
docker compose up -d mongo

# regenerate protobuf (only when proto/sync.proto changes)
docker compose run --rm protogen

# run server
cd server && go run ./cmd/syncdraft

# run client (separate terminal)
cd client && npm install && npm run dev

# tests
cd server && go test ./...
cd client && npm test
npm run e2e          # from repo root, after server is up
```

Single-command full smoke: `make smoke` (provided in repo) — boots Mongo, starts server in background, runs e2e, tears down.

---

## 9. File layout (final)

```
syncdraft/
├── README.md
├── AGENTS.md
├── RESUME.md
├── LICENSE
├── docker-compose.yml
├── Makefile
├── .editorconfig
├── .gitignore
├── docs/
│   └── specs/
│       └── 2026-06-15-syncdraft-design.md   ← this file
├── proto/
│   ├── sync.proto
│   └── buf.gen.yaml
├── server/                                   ← Go module
│   ├── go.mod
│   ├── go.sum
│   ├── cmd/syncdraft/main.go
│   ├── internal/
│   │   ├── crdt/{rga.go, rga_test.go}
│   │   ├── hub/{hub.go, hub_test.go}
│   │   └── store/{mongo.go, store_test.go}
│   └── gen/syncdraftv1/sync.pb.go            ← generated, committed
├── client/                                   ← npm workspace
│   ├── package.json
│   ├── tsconfig.json
│   ├── vite.config.ts
│   ├── index.html
│   ├── src/
│   │   ├── main.tsx
│   │   ├── App.tsx
│   │   ├── crdt/{rga.ts, rga.test.ts}
│   │   ├── net/{ws.ts, ws.test.ts}
│   │   ├── components/Editor.tsx
│   │   └── gen/sync_pb.ts                    ← generated, committed
│   └── vitest.config.ts
└── scripts/
    └── e2e.mjs
```

---

## 10. Risks / known gaps (honest list)

- **Interleaving on backward-typed runs**: pure RGA exhibits one interleaving anomaly (Kleppmann *"Art of the Fugue"*). Acceptable for portfolio; documented in README.
- **No GC**: tombstones grow with delete count. Snapshotting masks it for short demos. Not an issue at portfolio scale.
- **No auth**: anyone with the URL edits. Documented as out-of-scope.
- **Single server**: hub holds rooms in memory; horizontal scale would need Redis pub/sub or similar. Out of scope.
- **No conflict resolution beyond CRDT**: e.g., user-visible "you were typing here" indicators. Out of scope.
- **TS / Go RGA divergence risk**: mitigated by a shared fixture file `testdata/convergence_cases.json` consumed by both test suites — same input ops, both must produce same output text.

---

## 11. Resume bullets (corrected)

```
SyncDraft — Multi-User Collaborative Text Editor (Go, React, WebSockets, MongoDB, Protobuf), 2026 — github.com/<user>/syncdraft
• Built a real-time collaborative editor handling concurrent character-level edits using a hand-rolled RGA (Replicated Growable Array) sequence CRDT, implemented identically in Go and TypeScript so both ends merge deterministically.
• Implemented a WebSocket hub in Go that totally orders operations across clients and broadcasts them as Protocol Buffers binary frames, with Mongo-backed snapshot + op-log persistence for crash recovery.
• Designed the React frontend with a 30 ms debounce on local-edit diffs to coalesce keystrokes into batched ops, and character-id-anchored caret tracking so concurrent remote edits don't displace the local cursor.
• Pinned protobuf-es + protoc-gen-go via buf for a single-source schema; codegen runs in Docker so contributors don't need protoc on PATH. Convergence verified by 100 randomized op-permutation tests in both languages and a 2-client E2E script.
```

---

## 12. Build sequence (autonomous)

1. Scaffold (dirs, `go.mod`, `package.json`, `tsconfig`, vite, docker-compose, Makefile, `.gitignore`, LICENSE).
2. Author `proto/sync.proto` + `buf.gen.yaml`; run `bufbuild/buf` container; commit generated files.
3. Implement Go RGA + tests.
4. Implement Go store (Mongo) + tests.
5. Implement Go hub + tests.
6. Wire `cmd/syncdraft/main.go`.
7. Implement TS RGA + tests; verify against shared fixtures.
8. Implement TS ws transport + tests.
9. Implement React Editor component.
10. Author `scripts/e2e.mjs`.
11. Run all tests + smoke.
12. Write README, AGENTS.md, RESUME.md.
13. Final review pass (code-reviewer + security-reviewer + second-opinion in parallel).
14. Hand off to user (no git push).
