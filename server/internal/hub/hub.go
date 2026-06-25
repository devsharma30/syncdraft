// Package hub manages live WebSocket connections grouped by document ID and
// fans out ops between them.
//
// One Hub per server. Per-document state (RGA + connections) is owned by a
// single goroutine that consumes a command channel — this serializes all
// reads/writes to the document state so we don't need locks around the RGA.
package hub

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	pb "github.com/devsharma30/syncdraft/server/gen"
	"github.com/devsharma30/syncdraft/server/internal/crdt"
	"github.com/devsharma30/syncdraft/server/internal/store"
)

// Conn is the minimal interface a connection must satisfy. The hub doesn't
// know it's a WebSocket; tests use a fake.
type Conn interface {
	Send(*pb.ServerFrame) error
	Close() error
	// ID is a per-connection unique string used as the broadcast skip key.
	ID() string
}

// Hub holds per-document rooms.
type Hub struct {
	mu    sync.Mutex
	rooms map[string]*room
	store store.Store

	// snapshotEvery N ops triggers a snapshot. 0 disables.
	snapshotEvery int
}

// New creates an empty hub backed by the given store. snapshotEvery=200 is the
// default; pass 0 in tests to disable automatic snapshotting.
func New(s store.Store, snapshotEvery int) *Hub {
	return &Hub{
		rooms:         map[string]*room{},
		store:         s,
		snapshotEvery: snapshotEvery,
	}
}

// Join adds conn to the room for docID, sending it the current snapshot.
// Blocks until the room is ready (snapshot loaded). Returns a function the
// caller invokes when the connection closes.
func (h *Hub) Join(ctx context.Context, docID string, conn Conn) (leave func(), err error) {
	r, err := h.getOrCreateRoom(ctx, docID)
	if err != nil {
		return nil, err
	}
	done := make(chan error, 1)
	select {
	case r.cmds <- joinCmd{conn: conn, done: done}:
	case <-r.stopped:
		return nil, errors.New("hub: room stopped")
	}
	select {
	case err := <-done:
		if err != nil {
			return nil, err
		}
	case <-r.stopped:
		return nil, errors.New("hub: room stopped")
	}
	return func() {
		// Best effort; if the hub is shutting down the channel may be closed.
		defer func() { _ = recover() }()
		r.cmds <- leaveCmd{connID: conn.ID()}
	}, nil
}

// Submit applies op to the document's RGA, persists it, and broadcasts it to
// every other conn in the room.
func (h *Hub) Submit(ctx context.Context, docID string, op *pb.Op, fromConnID string) error {
	r, err := h.getOrCreateRoom(ctx, docID)
	if err != nil {
		return err
	}
	done := make(chan error, 1)
	select {
	case r.cmds <- submitCmd{op: op, fromConnID: fromConnID, done: done}:
	case <-r.stopped:
		return errors.New("hub: room stopped")
	}
	select {
	case err := <-done:
		return err
	case <-r.stopped:
		return errors.New("hub: room stopped")
	}
}

// Shutdown closes all rooms and waits for their goroutines.
func (h *Hub) Shutdown() {
	h.mu.Lock()
	rooms := make([]*room, 0, len(h.rooms))
	for _, r := range h.rooms {
		rooms = append(rooms, r)
	}
	h.rooms = map[string]*room{}
	h.mu.Unlock()
	for _, r := range rooms {
		close(r.cmds)
		<-r.stopped
	}
}

func (h *Hub) getOrCreateRoom(ctx context.Context, docID string) (*room, error) {
	h.mu.Lock()
	if r, ok := h.rooms[docID]; ok {
		h.mu.Unlock()
		return r, nil
	}
	h.mu.Unlock()

	// Create outside the lock to avoid holding it during Mongo IO.
	r, err := newRoom(ctx, h.store, docID, h.snapshotEvery)
	if err != nil {
		return nil, err
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if existing, ok := h.rooms[docID]; ok {
		// Lost the race; tear down the one we just made.
		close(r.cmds)
		<-r.stopped
		return existing, nil
	}
	h.rooms[docID] = r
	return r, nil
}

// ----- room (per-document goroutine) -----

type room struct {
	docID         string
	rga           *crdt.RGA
	conns         map[string]Conn
	store         store.Store
	upToSeq       int64
	opsSinceSnap  int
	snapshotEvery int

	cmds    chan any
	stopped chan struct{}
}

type joinCmd struct {
	conn Conn
	done chan error
}

type leaveCmd struct {
	connID string
}

type submitCmd struct {
	op         *pb.Op
	fromConnID string
	done       chan error
}

func newRoom(ctx context.Context, s store.Store, docID string, snapshotEvery int) (*room, error) {
	rga := crdt.New("server-" + docID)
	upTo := int64(0)

	if s != nil {
		snap, err := s.LoadSnapshot(ctx, docID)
		if err != nil {
			return nil, err
		}
		if snap != nil {
			if err := rga.Load(snap.State); err != nil {
				return nil, err
			}
			upTo = snap.UpToSeq
		}
		ops, err := s.ReplayOps(ctx, docID, upTo)
		if err != nil {
			return nil, err
		}
		for _, op := range ops {
			if err := rga.Apply(op); err != nil {
				return nil, err
			}
			upTo++
		}
	}

	r := &room{
		docID:         docID,
		rga:           rga,
		conns:         map[string]Conn{},
		store:         s,
		upToSeq:       upTo,
		snapshotEvery: snapshotEvery,
		cmds:          make(chan any, 64),
		stopped:       make(chan struct{}),
	}
	go r.loop()
	return r, nil
}

func (r *room) loop() {
	defer close(r.stopped)
	for cmd := range r.cmds {
		switch c := cmd.(type) {
		case joinCmd:
			r.handleJoin(c)
		case leaveCmd:
			delete(r.conns, c.connID)
		case submitCmd:
			r.handleSubmit(c)
		}
	}
	for _, conn := range r.conns {
		_ = conn.Close()
	}
}

func (r *room) handleJoin(c joinCmd) {
	state, err := r.rga.Snapshot()
	if err != nil {
		c.done <- err
		return
	}
	frame := &pb.ServerFrame{
		Kind: &pb.ServerFrame_Snapshot{Snapshot: &pb.Snapshot{
			DocId:    r.docID,
			RgaState: state,
			Text:     r.rga.Materialize(),
			Lamport:  r.rga.Lamport,
		}},
	}
	if err := c.conn.Send(frame); err != nil {
		c.done <- err
		return
	}
	r.conns[c.conn.ID()] = c.conn
	c.done <- nil
}

func (r *room) handleSubmit(c submitCmd) {
	if c.op == nil {
		c.done <- errors.New("hub: nil op")
		return
	}
	c.op.DocId = r.docID
	if err := r.rga.Apply(c.op); err != nil {
		c.done <- err
		return
	}
	if r.store != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		seq, err := r.store.AppendOp(ctx, r.docID, c.op)
		cancel()
		if err != nil {
			log.Printf("hub: append op for %s: %v", r.docID, err)
			c.done <- err
			return
		}
		r.upToSeq = seq
		r.opsSinceSnap++
		if r.snapshotEvery > 0 && r.opsSinceSnap >= r.snapshotEvery {
			r.takeSnapshot()
			r.opsSinceSnap = 0
		}
	}
	frame := &pb.ServerFrame{Kind: &pb.ServerFrame_Op{Op: c.op}}
	for id, conn := range r.conns {
		if id == c.fromConnID {
			continue
		}
		if err := conn.Send(frame); err != nil {
			log.Printf("hub: send to %s failed: %v", id, err)
			_ = conn.Close()
			delete(r.conns, id)
		}
	}
	c.done <- nil
}

func (r *room) takeSnapshot() {
	state, err := r.rga.Snapshot()
	if err != nil {
		log.Printf("hub: snapshot %s: %v", r.docID, err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.store.WriteSnapshot(ctx, r.docID, state, r.rga.Materialize(), r.rga.Lamport, r.upToSeq); err != nil {
		log.Printf("hub: write snapshot %s: %v", r.docID, err)
	}
}
