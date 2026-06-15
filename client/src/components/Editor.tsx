import { useEffect, useRef, useState } from "react";
import { RGA, idFromProto, type LocalID } from "../crdt/rga.js";
import { connect, type Transport } from "../net/ws.js";
import type { Op, ServerFrame } from "../gen/sync_pb.js";

interface Props {
  docID: string;
  wsURL: string;
  /** A stable per-tab site id; e.g. crypto.randomUUID(). */
  siteID: string;
}

const DEBOUNCE_MS = 30;

/**
 * Editor wires a textarea to an RGA + WebSocket transport.
 *
 * Local edit flow:
 *   onChange -> diff(prev, next) -> queue ops -> debounce -> apply locally + send
 *
 * Remote op flow:
 *   ws frame -> rga.apply -> re-render text, restoring caret by char-id
 *
 * Caret is anchored to the LocalID of the visible character to its LEFT
 * (or null = at head). After a remote edit, we re-find that anchor in the
 * new visible-id list and place the caret to its right.
 */
export function Editor({ docID, wsURL, siteID }: Props) {
  const rgaRef = useRef<RGA>(new RGA(siteID));
  const [text, setText] = useState("");
  const [status, setStatus] = useState<"connecting" | "open" | "reconnecting" | "closed">("connecting");
  const transportRef = useRef<Transport | null>(null);
  const taRef = useRef<HTMLTextAreaElement>(null);

  // Debounced diff queue: we capture the textarea value on every change,
  // then on a 30ms timer we diff against the materialized RGA and emit ops.
  const pendingValue = useRef<string | null>(null);
  const debounceHandle = useRef<number | null>(null);

  const flushLocalEdits = () => {
    debounceHandle.current = null;
    const next = pendingValue.current;
    if (next == null) return;
    pendingValue.current = null;

    const rga = rgaRef.current;
    const before = rga.materialize();
    if (next === before) return;

    const ops = diffToOps(rga, before, next);
    for (const op of ops) {
      transportRef.current?.send(op);
    }
    setText(rga.materialize());
  };

  const scheduleFlush = () => {
    if (debounceHandle.current != null) return;
    debounceHandle.current = window.setTimeout(flushLocalEdits, DEBOUNCE_MS);
  };

  // Apply a remote frame.
  const onFrame = (frame: ServerFrame) => {
    const rga = rgaRef.current;
    if (frame.kind.case === "snapshot") {
      // The wire snapshot's rga_state is JSON-encoded by the server in the
      // same shape as our SnapshotPayload type — load it directly so the
      // client's RGA holds the *real* server-side character IDs. This is
      // the only way subsequent ops merge correctly post-reconnect.
      const snap = frame.kind.value;
      const fresh = new RGA(siteID);
      const stateBytes = snap.rgaState;
      if (stateBytes && stateBytes.length > 0) {
        const stateText = new TextDecoder().decode(stateBytes);
        fresh.loadSnapshot(stateText);
      }
      rgaRef.current = fresh;
      setText(fresh.materialize());
      return;
    }
    if (frame.kind.case === "op") {
      const anchor = leftAnchor(taRef.current, rga);
      rga.apply(frame.kind.value);
      const newText = rga.materialize();
      setText(newText);
      // Restore caret on next paint, anchored by the *character ID* to the
      // left of the caret (so concurrent remote edits to our left don't
      // displace the cursor).
      requestAnimationFrame(() => restoreCaretByID(rga, taRef.current, anchor));
    }
  };

  useEffect(() => {
    setStatus("connecting");
    const t = connect({
      url: wsURL,
      docID,
      onFrame,
      onStatus: (s) => setStatus(s),
    });
    transportRef.current = t;
    return () => {
      t.close();
      if (debounceHandle.current != null) {
        clearTimeout(debounceHandle.current);
        debounceHandle.current = null;
      }
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [docID, wsURL]);

  const handleChange = (e: React.ChangeEvent<HTMLTextAreaElement>) => {
    pendingValue.current = e.target.value;
    setText(e.target.value); // optimistic local render
    scheduleFlush();
  };

  return (
    <div style={{ display: "flex", flexDirection: "column", height: "100%" }}>
      <header style={{ padding: 8, borderBottom: "1px solid #ddd", fontFamily: "system-ui" }}>
        <strong>SyncDraft</strong>
        <span style={{ marginLeft: 12, color: "#666" }}>
          doc: <code>{docID}</code> · site: <code>{siteID.slice(0, 8)}</code> · status: <code>{status}</code>
        </span>
      </header>
      <textarea
        ref={taRef}
        value={text}
        onChange={handleChange}
        spellCheck={false}
        style={{
          flex: 1,
          padding: 12,
          border: "none",
          outline: "none",
          fontFamily: "ui-monospace, monospace",
          fontSize: 14,
          resize: "none",
        }}
      />
    </div>
  );
}

/**
 * leftAnchor returns the LocalID of the visible character immediately to the
 * left of the caret, or null if the caret is at position 0 (i.e. anchored to
 * ROOT). Used to pin the caret across remote edits.
 */
function leftAnchor(ta: HTMLTextAreaElement | null, rga: RGA): { id: LocalID | null } | null {
  if (!ta) return null;
  const start = ta.selectionStart;
  if (start <= 0) return { id: null };
  const visible = rga.visibleIDs();
  // The character at `start-1` is the one just to the left of the caret.
  if (start - 1 < visible.length) {
    return { id: visible[start - 1] };
  }
  return { id: visible[visible.length - 1] ?? null };
}

function restoreCaretByID(rga: RGA, ta: HTMLTextAreaElement | null, anchor: { id: LocalID | null } | null) {
  if (!ta || !anchor) return;
  if (anchor.id === null) {
    ta.setSelectionRange(0, 0);
    return;
  }
  const visible = rga.visibleIDs();
  for (let i = 0; i < visible.length; i++) {
    if (visible[i].lamport === anchor.id.lamport && visible[i].site === anchor.id.site) {
      ta.setSelectionRange(i + 1, i + 1);
      return;
    }
  }
  // Anchor was deleted; fall back to end-of-doc.
  ta.setSelectionRange(visible.length, visible.length);
}

/**
 * diffToOps is the local edit -> RGA op converter. We compute a common prefix
 * and common suffix; the middle (what was deleted from `before`, what was
 * inserted from `after`) becomes ops.
 */
function diffToOps(rga: RGA, before: string, after: string): Op[] {
  // Common prefix.
  let pre = 0;
  while (pre < before.length && pre < after.length && before[pre] === after[pre]) pre++;
  // Common suffix.
  let sufB = before.length;
  let sufA = after.length;
  while (sufB > pre && sufA > pre && before[sufB - 1] === after[sufA - 1]) {
    sufB--;
    sufA--;
  }

  const visible = rga.visibleIDs();
  const ops: Op[] = [];

  // 1. Delete the removed slice (visible[pre .. sufB-1]).
  for (let i = pre; i < sufB; i++) {
    const op = rga.localDelete(visible[i]);
    ops.push(op);
  }

  // 2. Insert each new char after its left neighbour. The neighbour is the
  // visible character at position pre-1 in the *original* visibleIDs (or ROOT
  // if pre === 0). After the deletes above, that neighbour is still present
  // (deletes only tombstoned characters at indices >= pre).
  let parent: LocalID = pre === 0 ? RGA.rootID() : visible[pre - 1];
  for (let i = pre; i < sufA; i++) {
    const ch = after[i];
    const op = rga.localInsert(parent, ch);
    if (op.kind.case === "insert") parent = idFromProto(op.kind.value.id);
    ops.push(op);
  }

  return ops;
}
