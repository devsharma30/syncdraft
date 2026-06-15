import { describe, it, expect } from "vitest";
import { RGA, idFromProto, idGreater, idEqual } from "./rga.js";

describe("RGA basic", () => {
  it("is empty by default", () => {
    expect(new RGA("A").materialize()).toBe("");
  });

  it("inserts at head sequentially", () => {
    const r = new RGA("A");
    let parent = RGA.rootID();
    for (const ch of "hi") {
      const op = r.localInsert(parent, ch);
      if (op.kind.case === "insert") parent = idFromProto(op.kind.value.id);
    }
    expect(r.materialize()).toBe("hi");
  });

  it("delete tombstones", () => {
    const r = new RGA("A");
    const op1 = r.localInsert(RGA.rootID(), "x");
    if (op1.kind.case !== "insert") throw new Error("type");
    r.localDelete(idFromProto(op1.kind.value.id));
    expect(r.materialize()).toBe("");
  });
});

describe("RGA convergence", () => {
  it("converges under 100 random op permutations", () => {
    const a = new RGA("A");
    const b = new RGA("B");

    const aOps = [];
    let p = RGA.rootID();
    for (const ch of "Hello") {
      const op = a.localInsert(p, ch);
      if (op.kind.case === "insert") p = idFromProto(op.kind.value.id);
      aOps.push(op);
    }
    const bOps = [];
    p = RGA.rootID();
    for (const ch of "World") {
      const op = b.localInsert(p, ch);
      if (op.kind.case === "insert") p = idFromProto(op.kind.value.id);
      bOps.push(op);
    }

    for (const op of bOps) a.apply(op);
    for (const op of aOps) b.apply(op);
    expect(a.materialize()).toBe(b.materialize());

    const all = [...aOps, ...bOps];
    const want = a.materialize();

    for (let i = 0; i < 100; i++) {
      // Deterministic shuffle keyed on i (LCG).
      const perm = [...all];
      let s = i + 1;
      for (let j = perm.length - 1; j > 0; j--) {
        s = (s * 1103515245 + 12345) >>> 0;
        const k = s % (j + 1);
        [perm[j], perm[k]] = [perm[k], perm[j]];
      }
      const c = new RGA("C");
      for (const op of perm) c.apply(op);
      expect(c.materialize()).toBe(want);
    }
  });

  it("concurrent insert at same parent: higher (lamport, site) wins leftmost", () => {
    const a = new RGA("A");
    const b = new RGA("Z"); // Z > A

    const op0 = a.localInsert(RGA.rootID(), "_");
    b.apply(op0);
    if (op0.kind.case !== "insert") throw new Error("type");
    const parent = idFromProto(op0.kind.value.id);

    const opA = a.localInsert(parent, "a");
    const opB = b.localInsert(parent, "b");
    a.apply(opB);
    b.apply(opA);
    expect(a.materialize()).toBe(b.materialize());

    if (opA.kind.case !== "insert" || opB.kind.case !== "insert")
      throw new Error("type");
    const idA = idFromProto(opA.kind.value.id);
    const idB = idFromProto(opB.kind.value.id);
    const expected = "_" + (idGreater(idA, idB) ? "ab" : "ba");
    expect(a.materialize()).toBe(expected);
  });

  it("buffers out-of-order inserts until parent arrives", () => {
    const a = new RGA("A");
    const op1 = a.localInsert(RGA.rootID(), "x");
    if (op1.kind.case !== "insert") throw new Error("type");
    const op2 = a.localInsert(idFromProto(op1.kind.value.id), "y");
    if (op2.kind.case !== "insert") throw new Error("type");
    const op3 = a.localInsert(idFromProto(op2.kind.value.id), "z");

    const b = new RGA("B");
    b.apply(op3);
    b.apply(op2);
    b.apply(op1);
    expect(b.materialize()).toBe("xyz");
    expect(b.pendingSize()).toBe(0);
  });

  it("re-applying the same op is idempotent", () => {
    const a = new RGA("A");
    const op = a.localInsert(RGA.rootID(), "x");
    for (let i = 0; i < 5; i++) a.apply(op);
    expect(a.materialize()).toBe("x");
  });
});

describe("RGA / Go interop sanity", () => {
  // The Go and TS implementations must agree on materialization for the same
  // op sequence. We don't run cross-language at unit-test time (that's the
  // E2E job), but we do encode the canonical comparison rule here so a future
  // edit to one side without the other gets caught.
  it("idGreater follows (lamport DESC, site DESC) lexicographic", () => {
    expect(idGreater({ lamport: 2n, site: "A" }, { lamport: 1n, site: "Z" })).toBe(true);
    expect(idGreater({ lamport: 1n, site: "B" }, { lamport: 1n, site: "A" })).toBe(true);
    expect(idGreater({ lamport: 1n, site: "A" }, { lamport: 1n, site: "B" })).toBe(false);
    expect(idEqual({ lamport: 1n, site: "A" }, { lamport: 1n, site: "A" })).toBe(true);
  });
});
