// TypeScript mirror of the server RGA. Identical algorithm — sibling
// tiebreaker (lamport DESC, site DESC), pending-op buffer keyed by missing
// parent, observe-then-bump Lamport on every received op.
//
// The wire format uses bigint for uint64 (matching protobuf-es); we work
// with bigint throughout this module so there's no risk of precision loss.
//
// This module is deliberately framework-free — no React, no DOM. The Editor
// component owns DOM concerns; this module owns merge correctness.

import { create } from "@bufbuild/protobuf";
import {
  OpSchema,
  OpIDSchema,
  type Op,
  type OpID,
} from "../gen/sync_pb.js";

/** Local immutable ID type used for map keys. */
export type LocalID = { lamport: bigint; site: string };

const ROOT: LocalID = { lamport: 0n, site: "" };

export function isRoot(id: LocalID): boolean {
  return id.lamport === 0n && id.site === "";
}

export function idEqual(a: LocalID, b: LocalID): boolean {
  return a.lamport === b.lamport && a.site === b.site;
}

/** True iff a > b under the canonical (lamport, site) lexicographic order. */
export function idGreater(a: LocalID, b: LocalID): boolean {
  if (a.lamport !== b.lamport) return a.lamport > b.lamport;
  return a.site > b.site;
}

export function idKey(id: LocalID): string {
  return `${id.lamport}@${id.site}`;
}

export function idFromProto(p: OpID | undefined): LocalID {
  if (!p) return ROOT;
  return { lamport: p.lamport, site: p.site };
}

export function idToProto(id: LocalID): OpID {
  return create(OpIDSchema, { lamport: id.lamport, site: id.site });
}

interface Node {
  id: LocalID;
  parent: LocalID;
  ch: string;
  tomb: boolean;
  children: LocalID[]; // ordered by RGA sibling rule (greater first)
}

export class RGA {
  site: string;
  lamport: bigint = 0n;
  // keyed by idKey(LocalID)
  private nodes: Map<string, Node> = new Map();
  private pending: Map<string, Op[]> = new Map();

  constructor(site: string) {
    this.site = site;
    this.nodes.set(idKey(ROOT), {
      id: ROOT,
      parent: ROOT,
      ch: "",
      tomb: false,
      children: [],
    });
  }

  private observeLamport(seen: bigint): void {
    if (seen > this.lamport) this.lamport = seen;
  }

  /** Fresh local insert. Returns the wire op. */
  localInsert(parent: LocalID, ch: string): Op {
    if (!this.nodes.has(idKey(parent))) {
      throw new Error(`crdt: unknown parent ${idKey(parent)}`);
    }
    this.lamport++;
    const id: LocalID = { lamport: this.lamport, site: this.site };
    const op = create(OpSchema, {
      kind: {
        case: "insert",
        value: {
          id: idToProto(id),
          parent: idToProto(parent),
          ch,
        },
      },
    });
    this.apply(op);
    return op;
  }

  localDelete(target: LocalID): Op {
    if (!this.nodes.has(idKey(target))) {
      throw new Error(`crdt: unknown target ${idKey(target)}`);
    }
    if (isRoot(target)) throw new Error("crdt: cannot delete ROOT");
    this.lamport++;
    const op = create(OpSchema, {
      kind: { case: "delete", value: { target: idToProto(target) } },
    });
    this.apply(op);
    return op;
  }

  apply(op: Op): void {
    if (op.kind.case === "insert") {
      this.applyInsert(op);
    } else if (op.kind.case === "delete") {
      this.applyDelete(op);
    }
  }

  private applyInsert(op: Op): void {
    if (op.kind.case !== "insert") return;
    const ins = op.kind.value;
    const id = idFromProto(ins.id);
    if (isRoot(id)) throw new Error("crdt: insert with ROOT id");
    if (this.nodes.has(idKey(id))) return; // idempotent

    const parent = idFromProto(ins.parent);
    const parentNode = this.nodes.get(idKey(parent));
    if (!parentNode) {
      const key = idKey(parent);
      const arr = this.pending.get(key) ?? [];
      arr.push(op);
      this.pending.set(key, arr);
      return;
    }

    this.observeLamport(id.lamport);
    const node: Node = {
      id,
      parent,
      ch: ins.ch,
      tomb: false,
      children: [],
    };
    this.nodes.set(idKey(id), node);

    // Find the leftmost position where the existing sibling has ID < new ID.
    let insertAt = parentNode.children.length;
    for (let i = 0; i < parentNode.children.length; i++) {
      if (idGreater(id, parentNode.children[i])) {
        insertAt = i;
        break;
      }
    }
    parentNode.children.splice(insertAt, 0, id);

    // Drain pending ops waiting on this id.
    this.drainPending(id);
  }

  private applyDelete(op: Op): void {
    if (op.kind.case !== "delete") return;
    const target = idFromProto(op.kind.value.target);
    if (isRoot(target)) throw new Error("crdt: cannot delete ROOT");
    const node = this.nodes.get(idKey(target));
    if (!node) {
      const key = idKey(target);
      const arr = this.pending.get(key) ?? [];
      arr.push(op);
      this.pending.set(key, arr);
      return;
    }
    node.tomb = true;
  }

  private drainPending(arrived: LocalID): void {
    const key = idKey(arrived);
    const queue = this.pending.get(key);
    if (!queue) return;
    this.pending.delete(key);
    for (const op of queue) this.apply(op);
  }

  /** Materialized text — in-order tree walk skipping tombstones. */
  materialize(): string {
    const out: string[] = [];
    this.walk(ROOT, out);
    return out.join("");
  }

  private walk(start: LocalID, out: string[]): void {
    const n = this.nodes.get(idKey(start));
    if (!n) return;
    if (!isRoot(start) && !n.tomb) out.push(n.ch);
    for (const ch of n.children) this.walk(ch, out);
  }

  /** Visible IDs in materialization order — used by the Editor for caret tracking. */
  visibleIDs(): LocalID[] {
    const out: LocalID[] = [];
    this.collectVisible(ROOT, out);
    return out;
  }

  private collectVisible(start: LocalID, out: LocalID[]): void {
    const n = this.nodes.get(idKey(start));
    if (!n) return;
    if (!isRoot(start) && !n.tomb) out.push(start);
    for (const ch of n.children) this.collectVisible(ch, out);
  }

  /** Pending count — exposed for tests. */
  pendingSize(): number {
    let n = 0;
    for (const arr of this.pending.values()) n += arr.length;
    return n;
  }

  /** Returns the ROOT sentinel (handy for inserting at head). */
  static rootID(): LocalID {
    return ROOT;
  }

  /**
   * Load replaces the RGA's state from a server-issued JSON snapshot. The
   * snapshot format is identical on the Go and TS sides (defined in
   * server/internal/crdt/rga.go SnapshotPayload). The local site identifier
   * is preserved.
   */
  loadSnapshot(json: string): void {
    const payload: SnapshotPayload = JSON.parse(json, (key, value) => {
      // JSON-encoded uint64 in Go ends up as a JSON number; convert known
      // bigint fields back to bigint.
      if (key === "lamport" && typeof value === "number") return BigInt(value);
      if (key === "lamport" && typeof value === "string") return BigInt(value);
      return value;
    });
    this.lamport = typeof payload.lamport === "bigint" ? payload.lamport : BigInt(payload.lamport ?? 0);
    this.nodes = new Map();
    this.nodes.set(idKey(ROOT), { id: ROOT, parent: ROOT, ch: "", tomb: false, children: [] });
    for (const nw of payload.nodes ?? []) {
      const id = { lamport: BigInt(nw.id.lamport), site: nw.id.site };
      const parent = { lamport: BigInt(nw.parent.lamport), site: nw.parent.site };
      const children = (nw.children ?? []).map((c: { lamport: number | string | bigint; site: string }) => ({
        lamport: BigInt(c.lamport),
        site: c.site,
      }));
      this.nodes.set(idKey(id), {
        id,
        parent,
        ch: nw.ch ?? "",
        tomb: !!nw.tomb,
        children,
      });
    }
    this.pending = new Map();
  }
}

interface SnapshotPayload {
  lamport: bigint | number | string;
  nodes: Array<{
    id: { lamport: number | string | bigint; site: string };
    parent: { lamport: number | string | bigint; site: string };
    ch: string;
    tomb: boolean;
    children: Array<{ lamport: number | string | bigint; site: string }>;
  }>;
}
