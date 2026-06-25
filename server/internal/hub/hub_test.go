package hub

import (
	"context"
	"sync"
	"testing"
	"time"

	pb "github.com/devsharma30/syncdraft/server/gen"
)

// fakeConn captures sent frames in memory.
type fakeConn struct {
	id     string
	mu     sync.Mutex
	frames []*pb.ServerFrame
	closed bool
}

func (f *fakeConn) Send(fr *pb.ServerFrame) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.frames = append(f.frames, fr)
	return nil
}

func (f *fakeConn) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}

func (f *fakeConn) ID() string { return f.id }

func (f *fakeConn) Frames() []*pb.ServerFrame {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*pb.ServerFrame, len(f.frames))
	copy(out, f.frames)
	return out
}

func TestJoinSendsSnapshot(t *testing.T) {
	h := New(nil, 0)
	defer h.Shutdown()
	c := &fakeConn{id: "c1"}
	leave, err := h.Join(context.Background(), "doc1", c)
	if err != nil {
		t.Fatal(err)
	}
	defer leave()

	frames := c.Frames()
	if len(frames) != 1 {
		t.Fatalf("expected 1 frame (snapshot), got %d", len(frames))
	}
	if frames[0].GetSnapshot() == nil {
		t.Fatalf("first frame should be snapshot, got %T", frames[0].GetKind())
	}
}

func TestSubmitFansOutToOthersExceptSender(t *testing.T) {
	h := New(nil, 0)
	defer h.Shutdown()
	a := &fakeConn{id: "a"}
	b := &fakeConn{id: "b"}
	c := &fakeConn{id: "c"}
	for _, conn := range []*fakeConn{a, b, c} {
		leave, err := h.Join(context.Background(), "doc1", conn)
		if err != nil {
			t.Fatal(err)
		}
		defer leave()
	}

	op := &pb.Op{
		Kind: &pb.Op_Insert{Insert: &pb.InsertOp{
			Id:     &pb.OpID{Lamport: 1, Site: "client-a"},
			Parent: &pb.OpID{},
			Ch:     "x",
		}},
	}
	if err := h.Submit(context.Background(), "doc1", op, "a"); err != nil {
		t.Fatal(err)
	}

	// Each conn already received the snapshot. Sender (a) should still have
	// only that snapshot; b and c should have snapshot + op.
	if len(a.Frames()) != 1 {
		t.Fatalf("sender should not receive its own op echo, got %d frames", len(a.Frames()))
	}
	for _, conn := range []*fakeConn{b, c} {
		frames := conn.Frames()
		if len(frames) != 2 {
			t.Fatalf("%s expected 2 frames (snap+op), got %d", conn.id, len(frames))
		}
		if frames[1].GetOp() == nil {
			t.Fatalf("%s second frame should be op", conn.id)
		}
	}
}

func TestLeaveStopsBroadcasts(t *testing.T) {
	h := New(nil, 0)
	defer h.Shutdown()

	a := &fakeConn{id: "a"}
	b := &fakeConn{id: "b"}
	leaveA, err := h.Join(context.Background(), "doc1", a)
	if err != nil {
		t.Fatal(err)
	}
	leaveB, err := h.Join(context.Background(), "doc1", b)
	if err != nil {
		t.Fatal(err)
	}

	leaveA() // remove a
	// Tiny wait for the leave command to drain.
	time.Sleep(50 * time.Millisecond)

	op := &pb.Op{
		Kind: &pb.Op_Insert{Insert: &pb.InsertOp{
			Id:     &pb.OpID{Lamport: 1, Site: "client-b"},
			Parent: &pb.OpID{},
			Ch:     "y",
		}},
	}
	if err := h.Submit(context.Background(), "doc1", op, "b"); err != nil {
		t.Fatal(err)
	}

	if len(a.Frames()) != 1 {
		t.Fatalf("a should still have only snapshot (left before submit), got %d", len(a.Frames()))
	}
	leaveB()
}

func TestRoomReuseAcrossJoins(t *testing.T) {
	h := New(nil, 0)
	defer h.Shutdown()

	a := &fakeConn{id: "a"}
	leaveA, _ := h.Join(context.Background(), "doc1", a)
	op := &pb.Op{
		Kind: &pb.Op_Insert{Insert: &pb.InsertOp{
			Id:     &pb.OpID{Lamport: 1, Site: "x"},
			Parent: &pb.OpID{},
			Ch:     "h",
		}},
	}
	if err := h.Submit(context.Background(), "doc1", op, "a"); err != nil {
		t.Fatal(err)
	}
	leaveA()
	time.Sleep(50 * time.Millisecond)

	// New connection joins same doc; snapshot must reflect the prior op.
	b := &fakeConn{id: "b"}
	leaveB, err := h.Join(context.Background(), "doc1", b)
	if err != nil {
		t.Fatal(err)
	}
	defer leaveB()
	frames := b.Frames()
	if len(frames) != 1 || frames[0].GetSnapshot() == nil {
		t.Fatalf("expected snapshot frame, got %+v", frames)
	}
	snap := frames[0].GetSnapshot()
	if snap.GetText() != "h" {
		t.Fatalf("expected snapshot text 'h', got %q", snap.GetText())
	}
}
