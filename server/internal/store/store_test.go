package store

import (
	"context"
	"os"
	"testing"
	"time"

	pb "github.com/devsharma30/syncdraft/server/gen"
)

func mongoURI() string {
	if v := os.Getenv("MONGO_URI"); v != "" {
		return v
	}
	return "mongodb://localhost:27017"
}

func newTestStore(t *testing.T) (*MongoStore, context.Context) {
	t.Helper()
	if os.Getenv("SYNCDRAFT_MONGO_TESTS") == "" {
		t.Skip("set SYNCDRAFT_MONGO_TESTS=1 to enable Mongo store tests (default backend is FileStore)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	t.Cleanup(cancel)
	s, err := ConnectMongo(ctx, mongoURI())
	if err != nil {
		t.Skipf("mongo not reachable at %s: %v (run `make mongo-up`)", mongoURI(), err)
	}
	t.Cleanup(func() {
		ctx2, c2 := context.WithTimeout(context.Background(), 5*time.Second)
		defer c2()
		_ = s.Close(ctx2)
	})
	return s, ctx
}

func TestSnapshotRoundTrip(t *testing.T) {
	s, ctx := newTestStore(t)
	doc := "test-snapshot-roundtrip"
	if err := s.DropDoc(ctx, doc); err != nil {
		t.Fatal(err)
	}

	if got, err := s.LoadSnapshot(ctx, doc); err != nil {
		t.Fatal(err)
	} else if got != nil {
		t.Fatalf("expected nil for missing snapshot, got %+v", got)
	}

	if err := s.WriteSnapshot(ctx, doc, []byte("opaque"), "hello", 42, 0); err != nil {
		t.Fatal(err)
	}
	got, err := s.LoadSnapshot(ctx, doc)
	if err != nil {
		t.Fatal(err)
	}
	if got == nil {
		t.Fatal("expected snapshot, got nil")
	}
	if string(got.State) != "opaque" || got.Text != "hello" || got.Lamport != 42 {
		t.Fatalf("snapshot mismatch: %+v", got)
	}
}

func TestAppendAndReplayOps(t *testing.T) {
	s, ctx := newTestStore(t)
	doc := "test-append-replay"
	if err := s.DropDoc(ctx, doc); err != nil {
		t.Fatal(err)
	}

	mkInsert := func(lamport uint64, site, ch string) *pb.Op {
		return &pb.Op{
			DocId: doc,
			Kind: &pb.Op_Insert{Insert: &pb.InsertOp{
				Id:     &pb.OpID{Lamport: lamport, Site: site},
				Parent: &pb.OpID{},
				Ch:     ch,
			}},
		}
	}

	for i, ch := range []string{"a", "b", "c"} {
		seq, err := s.AppendOp(ctx, doc, mkInsert(uint64(i+1), "X", ch))
		if err != nil {
			t.Fatal(err)
		}
		if seq != int64(i+1) {
			t.Fatalf("seq %d, want %d", seq, i+1)
		}
	}

	ops, err := s.ReplayOps(ctx, doc, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != 3 {
		t.Fatalf("got %d ops, want 3", len(ops))
	}
	wantChars := []string{"a", "b", "c"}
	for i, op := range ops {
		got := op.GetInsert().GetCh()
		if got != wantChars[i] {
			t.Fatalf("op %d: got %q want %q", i, got, wantChars[i])
		}
	}

	// Replay after seq=1 should return 2 ops (b, c).
	ops2, err := s.ReplayOps(ctx, doc, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(ops2) != 2 {
		t.Fatalf("got %d ops after seq=1, want 2", len(ops2))
	}
}

func TestUniqueDocSeqIndex(t *testing.T) {
	// Sanity: ensureIndexes must have created the unique compound index.
	s, ctx := newTestStore(t)
	cur, err := s.oplog.Indexes().List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cur.Close(ctx)
	found := false
	for cur.Next(ctx) {
		var idx map[string]any
		if err := cur.Decode(&idx); err != nil {
			t.Fatal(err)
		}
		if idx["name"] == "doc_seq_unique" {
			found = true
		}
	}
	if !found {
		t.Fatal("expected doc_seq_unique index")
	}
}
