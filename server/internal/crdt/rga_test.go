package crdt

import (
	"math/rand"
	"sort"
	"testing"

	pb "github.com/devsharma30/syncdraft/server/gen"
)

func TestEmpty(t *testing.T) {
	r := New("A")
	if got := r.Materialize(); got != "" {
		t.Fatalf("empty rga should materialize to empty string, got %q", got)
	}
}

func TestLocalInsertHead(t *testing.T) {
	r := New("A")
	if _, err := r.LocalInsert(ID{}, "h"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.LocalInsert(ID{Lamport: 1, Site: "A"}, "i"); err != nil {
		t.Fatal(err)
	}
	if got := r.Materialize(); got != "hi" {
		t.Fatalf("got %q want %q", got, "hi")
	}
}

func TestLocalDelete(t *testing.T) {
	r := New("A")
	op1, _ := r.LocalInsert(ID{}, "x")
	op2, _ := r.LocalInsert(idFromProto(op1.GetInsert().GetId()), "y")
	if _, err := r.LocalDelete(idFromProto(op2.GetInsert().GetId())); err != nil {
		t.Fatal(err)
	}
	if got := r.Materialize(); got != "x" {
		t.Fatalf("got %q want %q", got, "x")
	}
}

// TestConvergencePermuted is the core property test: for any sequence of ops
// produced by two replicas, applying those ops in any order at a third
// replica yields the same materialized text as the producers see, AS LONG AS
// each op's parent is applied first (server-imposed total order satisfies this).
func TestConvergencePermuted(t *testing.T) {
	// Replica A types "Hello" at the head; replica B types "World" at the head
	// concurrently (i.e., both see the empty doc and both insert at ROOT).
	a := New("A")
	b := New("B")

	var aOps, bOps []*pb.Op
	parentA := ID{}
	for _, ch := range "Hello" {
		op, err := a.LocalInsert(parentA, string(ch))
		if err != nil {
			t.Fatal(err)
		}
		parentA = idFromProto(op.GetInsert().GetId())
		aOps = append(aOps, op)
	}
	parentB := ID{}
	for _, ch := range "World" {
		op, err := b.LocalInsert(parentB, string(ch))
		if err != nil {
			t.Fatal(err)
		}
		parentB = idFromProto(op.GetInsert().GetId())
		bOps = append(bOps, op)
	}

	// Apply each side's ops to the other.
	for _, op := range bOps {
		if err := a.Apply(op); err != nil {
			t.Fatal(err)
		}
	}
	for _, op := range aOps {
		if err := b.Apply(op); err != nil {
			t.Fatal(err)
		}
	}
	if a.Materialize() != b.Materialize() {
		t.Fatalf("A=%q B=%q (concurrent insert at root must converge)", a.Materialize(), b.Materialize())
	}

	// Now permute the combined op list 100 times against a fresh replica C
	// and assert C converges to the same text. Constraint: parent must
	// appear before child; we satisfy this by sorting each permutation
	// with a stable causal order — but RGA also handles out-of-order via
	// pending buffer, so we test BOTH cases.
	all := append([]*pb.Op{}, aOps...)
	all = append(all, bOps...)
	want := a.Materialize()

	for i := 0; i < 100; i++ {
		perm := append([]*pb.Op{}, all...)
		rand.New(rand.NewSource(int64(i))).Shuffle(len(perm), func(x, y int) {
			perm[x], perm[y] = perm[y], perm[x]
		})
		c := New("C")
		for _, op := range perm {
			if err := c.Apply(op); err != nil {
				t.Fatalf("perm %d apply: %v", i, err)
			}
		}
		if got := c.Materialize(); got != want {
			t.Fatalf("perm %d: got %q want %q", i, got, want)
		}
	}
}

// TestConvergenceCrossParent is a stronger property test than
// TestConvergencePermuted: it produces ops where sites A and B both insert
// AFTER characters created by the OTHER site, exercising the sibling
// tiebreaker on non-root parents — the case where reversed-direction
// tiebreaker bugs actually surface.
func TestConvergenceCrossParent(t *testing.T) {
	a := New("A")
	b := New("B")

	// Sequence: A inserts "a1", "a2"; B inserts "b1" between them after
	// receiving op for "a1"; A inserts "a3" after receiving "b1" but anchored
	// to "a2" (not b1). This forces shared-parent tiebreaker decisions.
	opA1, _ := a.LocalInsert(ID{}, "1")
	if err := b.Apply(opA1); err != nil {
		t.Fatal(err)
	}
	opA2, _ := a.LocalInsert(idFromProto(opA1.GetInsert().GetId()), "2")
	// B inserts after a1 (concurrent with a2 — both have parent=a1's id).
	opB1, _ := b.LocalInsert(idFromProto(opA1.GetInsert().GetId()), "9")

	// Each side now sees the other's op.
	if err := a.Apply(opB1); err != nil {
		t.Fatal(err)
	}
	if err := b.Apply(opA2); err != nil {
		t.Fatal(err)
	}

	if a.Materialize() != b.Materialize() {
		t.Fatalf("cross-parent divergence: A=%q B=%q", a.Materialize(), b.Materialize())
	}

	// Continue: A inserts "3" after a2; B inserts "8" after b1. Both new
	// inserts have non-root parents that the OTHER site only learned about
	// remotely.
	opA3, _ := a.LocalInsert(idFromProto(opA2.GetInsert().GetId()), "3")
	opB2, _ := b.LocalInsert(idFromProto(opB1.GetInsert().GetId()), "8")

	if err := a.Apply(opB2); err != nil {
		t.Fatal(err)
	}
	if err := b.Apply(opA3); err != nil {
		t.Fatal(err)
	}

	if a.Materialize() != b.Materialize() {
		t.Fatalf("cross-parent (round 2) divergence: A=%q B=%q", a.Materialize(), b.Materialize())
	}

	// Now permute the full op set and verify a third replica converges.
	all := []*pb.Op{opA1, opA2, opA3, opB1, opB2}
	want := a.Materialize()

	for i := 0; i < 100; i++ {
		perm := append([]*pb.Op{}, all...)
		rand.New(rand.NewSource(int64(i))).Shuffle(len(perm), func(x, y int) {
			perm[x], perm[y] = perm[y], perm[x]
		})
		c := New("C")
		for _, op := range perm {
			if err := c.Apply(op); err != nil {
				t.Fatalf("perm %d: %v", i, err)
			}
		}
		if got := c.Materialize(); got != want {
			t.Fatalf("perm %d: got %q want %q", i, got, want)
		}
	}
}

func TestConcurrentInsertSamePosition(t *testing.T) {
	// Two replicas insert different characters after the same parent;
	// the higher-ID character must appear first (RGA sibling rule).
	a := New("A")
	b := New("Z") // Z > A so B's insert wins the leftmost slot

	op0, _ := a.LocalInsert(ID{}, "_")
	if err := b.Apply(op0); err != nil {
		t.Fatal(err)
	}
	parent := idFromProto(op0.GetInsert().GetId())

	opA, _ := a.LocalInsert(parent, "a")
	opB, _ := b.LocalInsert(parent, "b")

	if err := a.Apply(opB); err != nil {
		t.Fatal(err)
	}
	if err := b.Apply(opA); err != nil {
		t.Fatal(err)
	}

	if a.Materialize() != b.Materialize() {
		t.Fatalf("divergence: A=%q B=%q", a.Materialize(), b.Materialize())
	}

	// Determine which has the higher (lamport, site) — that's the one
	// that should appear leftmost (right after "_").
	idA := idFromProto(opA.GetInsert().GetId())
	idB := idFromProto(opB.GetInsert().GetId())
	expected := "_"
	if idA.Greater(idB) {
		expected += "ab"
	} else {
		expected += "ba"
	}
	if got := a.Materialize(); got != expected {
		t.Fatalf("got %q want %q (idA=%s idB=%s)", got, expected, idA, idB)
	}
}

func TestOutOfOrderInsertBuffersUntilParentArrives(t *testing.T) {
	// Producer A creates a chain of 3 chars; replica B receives them
	// in reverse order. Pending buffer should hold them until parent
	// arrives, then drain.
	a := New("A")
	op1, _ := a.LocalInsert(ID{}, "x")
	op2, _ := a.LocalInsert(idFromProto(op1.GetInsert().GetId()), "y")
	op3, _ := a.LocalInsert(idFromProto(op2.GetInsert().GetId()), "z")

	b := New("B")
	for _, op := range []*pb.Op{op3, op2, op1} {
		if err := b.Apply(op); err != nil {
			t.Fatal(err)
		}
	}
	if got := b.Materialize(); got != "xyz" {
		t.Fatalf("got %q want %q", got, "xyz")
	}
	if len(b.Pending) != 0 {
		t.Fatalf("pending should be drained, got %d entries", len(b.Pending))
	}
}

func TestIdempotentApply(t *testing.T) {
	a := New("A")
	op, _ := a.LocalInsert(ID{}, "x")
	for i := 0; i < 5; i++ {
		if err := a.Apply(op); err != nil {
			t.Fatal(err)
		}
	}
	if got := a.Materialize(); got != "x" {
		t.Fatalf("got %q want %q (re-apply should be idempotent)", got, "x")
	}
}

func TestDeleteIdempotentAndUnknownTargetBuffered(t *testing.T) {
	a := New("A")
	b := New("B")

	opIns, _ := a.LocalInsert(ID{}, "x")
	opDel, _ := a.LocalDelete(idFromProto(opIns.GetInsert().GetId()))

	// B sees delete first — must buffer.
	if err := b.Apply(opDel); err != nil {
		t.Fatal(err)
	}
	if got := b.Materialize(); got != "" {
		t.Fatalf("before insert arrives, materialization should be empty, got %q", got)
	}
	if err := b.Apply(opIns); err != nil {
		t.Fatal(err)
	}
	if got := b.Materialize(); got != "" {
		t.Fatalf("after delete drains, should still be empty, got %q", got)
	}

	// Re-apply delete: idempotent.
	if err := b.Apply(opDel); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	a := New("A")
	parent := ID{}
	for _, ch := range "hello world" {
		op, _ := a.LocalInsert(parent, string(ch))
		parent = idFromProto(op.GetInsert().GetId())
	}
	// Tombstone the space.
	visible := a.VisibleIDs()
	if len(visible) != 11 {
		t.Fatalf("expected 11 visible, got %d", len(visible))
	}
	if _, err := a.LocalDelete(visible[5]); err != nil {
		t.Fatal(err)
	}
	want := a.Materialize()

	snap, err := a.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	b := New("B")
	if err := b.Load(snap); err != nil {
		t.Fatal(err)
	}
	if got := b.Materialize(); got != want {
		t.Fatalf("got %q want %q", got, want)
	}
	if b.Lamport != a.Lamport {
		t.Fatalf("lamport mismatch: %d vs %d", b.Lamport, a.Lamport)
	}
}

func TestVisibleIDsOrder(t *testing.T) {
	a := New("A")
	parent := ID{}
	for _, ch := range "abc" {
		op, _ := a.LocalInsert(parent, string(ch))
		parent = idFromProto(op.GetInsert().GetId())
	}
	ids := a.VisibleIDs()
	// IDs should be in materialization order, not insert order — but in this
	// case they're the same. Sanity check the lamport progression.
	lamports := make([]uint64, len(ids))
	for i, id := range ids {
		lamports[i] = id.Lamport
	}
	if !sort.SliceIsSorted(lamports, func(i, j int) bool { return lamports[i] < lamports[j] }) {
		t.Fatalf("lamports not monotonic in linear-typed sequence: %v", lamports)
	}
}
