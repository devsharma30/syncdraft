# Resume-ready bullets — SyncDraft

## Short form (4 bullets, fits a one-line-per-bullet resume)

**SyncDraft** — Multi-User Collaborative Text Editor *(Go, React, TypeScript, WebSocket, Protocol Buffers, MongoDB)*, 2026 — `github.com/<user>/syncdraft`

- Built a real-time collaborative editor handling concurrent character-level edits using a hand-rolled **RGA (Replicated Growable Array)** sequence CRDT, implemented identically in Go and TypeScript with a JSON snapshot format both ends decode into the same id-keyed graph — so a reconnecting client picks up the *real* server-side character IDs, not a fabricated local chain.
- Implemented a **WebSocket hub in Go** that totally orders operations across clients on a per-document goroutine and broadcasts them as **Protocol Buffers** binary frames, with a swappable persistence layer (MongoDB or local file store with cached append-seq + fsync) for snapshot + op-log crash recovery.
- Designed the **React frontend** with a 30 ms debounce on local-edit diffs to coalesce keystrokes into batched ops, and **character-id-anchored caret tracking** (the cursor's left neighbour is stored as a `(lamport, site)` pair, not a numeric index) so concurrent remote edits don't displace the local cursor.
- Pinned the protobuf toolchain via **buf** (`@bufbuild/protobuf` + `protoc-gen-go`) for a single schema source; convergence verified by **100 randomized op-permutation tests** at both root and cross-parent positions in both languages, plus an end-to-end script that asserts client A, client B, and the server all materialize byte-identical text.

---

## Long form (technical interview talking points)

**What makes the project interview-worthy:**

1. **Honest CRDT choice.** RGA is a *sequence* CRDT — the right tool for ordered text. The first version of this project's spec used LWW-Element-Set, which is a *set* CRDT and would silently drop concurrent characters in a text document. Catching that mismatch *before* implementation, and switching to RGA with a documented tiebreaker rule (lamport DESC, site DESC), is the kind of decision that distinguishes "I integrated a library" from "I understand the algorithm."

2. **Two-language CRDT mirroring.** Both server (Go) and client (TS) apply the same ops with the same merge rules. This is what allows offline-tolerant editing: the client doesn't trust the server to merge — both ends merge, and convergence is guaranteed by the algorithm. Cross-language consistency is enforced by porting the same convergence test cases on both sides.

3. **Determinism under concurrent edits.** Every op carries an ID `(lamport_clock, site_id)`. When two replicas insert at the same parent character, the leftmost slot goes to the higher `(lamport, site)` lex-pair. This rule is consistent everywhere — that's the only way concurrent inserts converge.

4. **Causal delivery via single-server total order.** RGA requires that an op's parent is applied before the op itself. The server assigns a total order in an append-only oplog and broadcasts in that order, so clients never need to buffer in normal operation; the buffer-by-missing-parent path only kicks in on reconnect catch-up.

5. **Caret stability.** The Editor anchors the caret to the *character ID* immediately to its left, not to a numeric index. Remote edits to the left of the caret don't move the user's cursor — a subtle UX requirement that falls out naturally once you have stable character IDs.

6. **Production-pragma persistence.** A `Store` interface with two backends (MongoDB for production, JSON-file for local dev) was a deliberate trade-off when the original Docker-based Mongo path got blocked by a corporate registry config. The interface meant the swap was 30 lines, not a rewrite — and it's the kind of small structural decision that pays off when constraints change unexpectedly.

**Likely interview questions and prepared answers:**

| Q | A |
|---|---|
| "Why not Yjs?" | Yjs is excellent and what I'd reach for in production. For a learning project I wanted to write the merge logic by hand so I could explain the convergence proof, not just import it. |
| "Why not OT?" | OT requires a central server to transform ops; CRDTs converge without that constraint. RGA also extends naturally to offline mode and peer-to-peer, which OT does not. |
| "Why is the tiebreaker DESC, not ASC?" | Either works as long as every site uses the same direction. DESC matches Yjs / Automerge / Sypytkowski's reference, so future me has more code to compare against. |
| "What about interleaving anomalies?" | Kleppmann's *"Art of the Fugue"* (2023) shows pure RGA exhibits one interleaving anomaly on backward-typed runs. Documented as a known gap; would migrate to Fugue or YATA in a real product. |
| "How do you GC tombstones?" | I don't. Tombstones grow with delete count; periodic snapshots compact materialized text. Causal-stability GC is well-understood (drop tombstones once every replica has acknowledged them) and would be the natural next step. |
| "What's the failure mode if a client misses an op?" | The pending-by-parent buffer holds the orphan. On reconnect the client's `ClientHello` includes its known Lamport; the server replays missed ops from its oplog. |
