# AGENTS.md — context for AI coding assistants in this repo

## What this project is

Collaborative text editor with character-level CRDT merging. Go server + React/TS client + Protocol Buffers + WebSocket. Hand-rolled RGA (sequence CRDT), implemented identically in Go and TS so both sides merge deterministically.

Resume-shaped: under ~3000 LOC, builds and runs on a laptop, no auth or deploy infrastructure.

## Where things live

```
proto/sync.proto                       single wire-format source of truth
server/internal/crdt/rga.go            RGA — load-bearing convergence logic
server/internal/hub/hub.go             per-doc goroutine, fan-out, snapshot policy
server/internal/store/{store,file,mongo}.go
                                       Store interface + two backends
client/src/crdt/rga.ts                 TS mirror of server RGA
client/src/components/Editor.tsx       textarea, debounce, caret anchoring
scripts/e2e.mts                        2-client WS convergence E2E
docs/specs/2026-06-15-syncdraft-design.md
                                       full design — read this before changing CRDT or wire format
```

## Non-negotiables

1. **The Go RGA and TS RGA must agree.** Same tiebreaker direction (lamport DESC, site DESC), same materialization order, same Lamport bump rule (`max(seen, local)+1` on every received op). If you change one, change the other and re-run both unit suites + the E2E.
2. **Causal delivery via server total order.** The server is single-writer per doc; clients trust the server's order. Do NOT add multi-master writers without re-doing the analysis in the spec.
3. **Generated files are committed.** Don't add `make proto` to `make test` — contributors should not need `buf` installed.
4. **No mocked Mongo in tests.** The Mongo store test connects to a real Mongo or skips. Add fake stores by implementing the `Store` interface, not by mocking driver internals.

## Common tasks → which file

| You want to… | Edit |
|---|---|
| Change wire format | `proto/sync.proto` → `buf generate proto` → propagate types |
| Tune RGA tiebreaker | `server/internal/crdt/rga.go` AND `client/src/crdt/rga.ts` |
| Change snapshot policy | `server/internal/hub/hub.go` (`snapshotEvery`) |
| Add a persistence backend | implement `store.Store`, register in `cmd/syncdraft/main.go` |
| Change debounce | `client/src/components/Editor.tsx` (`DEBOUNCE_MS`) |
| Add a test convergence case | mirror it in `rga_test.go` AND `rga.test.ts` |

## Run / test cheatsheet

```bash
make test                  # Go + TS unit (Mongo store test skips if unreachable)
make smoke                 # boots server in bg, runs e2e, tears down
cd server && go test -race ./...   # detect data races (hub uses goroutines)
cd client && npx tsc --noEmit      # strict typecheck
```

## Pitfalls observed during build

- **brew tap mongodb/brew** requires `brew trust` and source-builds `mongodb-community`, which fails on Xcode 16. Use the file store backend or wait for an updated bottle. Documented in README §Run it.
- **Docker Hub auth** is corporate-locked on this machine; `docker pull` may fail. The codegen path uses `go install github.com/bufbuild/buf/cmd/buf` instead, which works.
- The generated `sync_pb.ts` uses `bigint` for `uint64` (lamport). Don't `Number()`-cast — precision loss past 2^53. The TS RGA threads bigint throughout.

## When in doubt

Read the design spec (`docs/specs/2026-06-15-syncdraft-design.md`). It's the source of truth for algorithm choices and out-of-scope decisions.
