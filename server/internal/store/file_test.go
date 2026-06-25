package store

import (
	"context"
	"testing"

	pb "github.com/devsharma30/syncdraft/server/gen"
)

func TestFileStoreSnapshotRoundTrip(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	if got, err := s.LoadSnapshot(ctx, "doc1"); err != nil {
		t.Fatal(err)
	} else if got != nil {
		t.Fatalf("expected nil, got %+v", got)
	}

	if err := s.WriteSnapshot(ctx, "doc1", []byte("opaque"), "hi", 5, 0); err != nil {
		t.Fatal(err)
	}
	got, err := s.LoadSnapshot(ctx, "doc1")
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || string(got.State) != "opaque" || got.Text != "hi" || got.Lamport != 5 {
		t.Fatalf("snapshot mismatch: %+v", got)
	}
}

func TestFileStoreAppendReplay(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	mk := func(l uint64, ch string) *pb.Op {
		return &pb.Op{Kind: &pb.Op_Insert{Insert: &pb.InsertOp{
			Id: &pb.OpID{Lamport: l, Site: "X"}, Parent: &pb.OpID{}, Ch: ch,
		}}}
	}
	for i, ch := range []string{"a", "b", "c"} {
		seq, err := s.AppendOp(ctx, "doc1", mk(uint64(i+1), ch))
		if err != nil {
			t.Fatal(err)
		}
		if seq != int64(i+1) {
			t.Fatalf("seq %d, want %d", seq, i+1)
		}
	}
	ops, err := s.ReplayOps(ctx, "doc1", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != 3 {
		t.Fatalf("got %d, want 3", len(ops))
	}
	want := []string{"a", "b", "c"}
	for i, op := range ops {
		if op.GetInsert().GetCh() != want[i] {
			t.Fatalf("op %d ch=%q want %q", i, op.GetInsert().GetCh(), want[i])
		}
	}

	ops2, err := s.ReplayOps(ctx, "doc1", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(ops2) != 2 {
		t.Fatalf("got %d after seq=1, want 2", len(ops2))
	}
}

func TestFileStoreDropDoc(t *testing.T) {
	dir := t.TempDir()
	s, _ := OpenFileStore(dir)
	ctx := context.Background()

	_, _ = s.AppendOp(ctx, "doc1", &pb.Op{Kind: &pb.Op_Insert{Insert: &pb.InsertOp{
		Id: &pb.OpID{Lamport: 1, Site: "X"}, Parent: &pb.OpID{}, Ch: "x",
	}}})
	_ = s.WriteSnapshot(ctx, "doc1", []byte("s"), "x", 1, 1)
	if err := s.DropDoc(ctx, "doc1"); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.LoadSnapshot(ctx, "doc1"); got != nil {
		t.Fatalf("snapshot should be gone")
	}
	if ops, _ := s.ReplayOps(ctx, "doc1", 0); len(ops) != 0 {
		t.Fatalf("oplog should be empty, got %d", len(ops))
	}
}
