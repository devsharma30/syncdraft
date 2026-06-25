// Package crdt implements a Replicated Growable Array (RGA) sequence CRDT
// for collaborative text editing.
//
// Each character is a node identified by (lamport, site). Sibling order under
// the same parent is determined by lexicographic comparison on (lamport, site)
// — newer-first. The materialized text is the in-order tree walk skipping
// tombstones.
//
// Op delivery: this implementation tolerates out-of-order arrival via a
// pending-by-parent buffer, but in normal operation the server totally orders
// ops in an append-only log and broadcasts in that order, so client-side
// buffering is rarely exercised.
package crdt

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	pb "github.com/devsharma30/syncdraft/server/gen"
)

// ID is a (lamport, site) pair. The zero value (0, "") denotes ROOT.
type ID struct {
	Lamport uint64 `json:"lamport"`
	Site    string `json:"site"`
}

// IsRoot reports whether id is the sentinel root identifier.
func (id ID) IsRoot() bool { return id.Lamport == 0 && id.Site == "" }

// Less returns true if id orders before other under the canonical RGA
// sibling tiebreaker. Higher (lamport, site) sorts to the left, so for the
// linear walk we want the *greater* ID to come first.
//
// For sibling-list insertion we use Greater (id > sibling) to mean "insert
// before this sibling".
func (id ID) Less(other ID) bool {
	if id.Lamport != other.Lamport {
		return id.Lamport < other.Lamport
	}
	return id.Site < other.Site
}

// Greater is the inverse of Less.
func (id ID) Greater(other ID) bool {
	if id.Lamport != other.Lamport {
		return id.Lamport > other.Lamport
	}
	return id.Site > other.Site
}

// Equal reports identifier equality.
func (id ID) Equal(other ID) bool {
	return id.Lamport == other.Lamport && id.Site == other.Site
}

// String renders an ID as "lamport@site".
func (id ID) String() string {
	if id.IsRoot() {
		return "ROOT"
	}
	return fmt.Sprintf("%d@%s", id.Lamport, id.Site)
}

func idFromProto(p *pb.OpID) ID {
	if p == nil {
		return ID{}
	}
	return ID{Lamport: p.GetLamport(), Site: p.GetSite()}
}

func (id ID) toProto() *pb.OpID {
	return &pb.OpID{Lamport: id.Lamport, Site: id.Site}
}

// node is one element of the RGA. children are the nodes whose Parent == this
// node's ID, ordered by RGA sibling rule (greater ID first).
type node struct {
	ID       ID
	Parent   ID
	Ch       string
	Tomb     bool
	Children []ID // child IDs in materialization order
}

// RGA is a single-document Replicated Growable Array. Not safe for concurrent
// use; callers must serialize access (the hub does so per-document).
type RGA struct {
	Site    string
	Lamport uint64
	Nodes   map[ID]*node
	// Pending ops keyed by the missing parent (Insert) or missing target
	// (Delete) they depend on.
	Pending map[ID][]*pb.Op
}

// New returns an empty RGA bound to the given site identifier.
func New(site string) *RGA {
	root := &node{ID: ID{}, Parent: ID{}}
	return &RGA{
		Site:    site,
		Lamport: 0,
		Nodes:   map[ID]*node{{}: root},
		Pending: map[ID][]*pb.Op{},
	}
}

// observeLamport advances the local clock to max(local, seen) so subsequent
// local ops causally follow received ones.
func (r *RGA) observeLamport(seen uint64) {
	if seen > r.Lamport {
		r.Lamport = seen
	}
}

// LocalInsert inserts ch after the visible character whose ID is parent
// (or at head if parent.IsRoot()), allocates a fresh ID, and returns the op.
// The op MUST be applied to the local state by Apply() — callers should send
// it to the hub which echoes it back, OR call ApplyOwn (helper below) for a
// cleaner local-only flow.
func (r *RGA) LocalInsert(parent ID, ch string) (*pb.Op, error) {
	if _, ok := r.Nodes[parent]; !ok {
		return nil, fmt.Errorf("crdt: unknown parent %s", parent)
	}
	r.Lamport++
	id := ID{Lamport: r.Lamport, Site: r.Site}
	op := &pb.Op{
		Kind: &pb.Op_Insert{Insert: &pb.InsertOp{
			Id:     id.toProto(),
			Parent: parent.toProto(),
			Ch:     ch,
		}},
	}
	if err := r.Apply(op); err != nil {
		return nil, err
	}
	return op, nil
}

// LocalDelete tombstones target locally and returns the op.
func (r *RGA) LocalDelete(target ID) (*pb.Op, error) {
	if _, ok := r.Nodes[target]; !ok {
		return nil, fmt.Errorf("crdt: unknown target %s", target)
	}
	if target.IsRoot() {
		return nil, errors.New("crdt: cannot delete ROOT")
	}
	r.Lamport++ // delete observes a clock tick too, so causal ordering holds
	op := &pb.Op{
		Kind: &pb.Op_Delete{Delete: &pb.DeleteOp{
			Target: target.toProto(),
		}},
	}
	if err := r.Apply(op); err != nil {
		return nil, err
	}
	return op, nil
}

// Apply applies a single op (local or remote). Idempotent: applying the same
// insert twice is a no-op; applying a delete to an already-tombstoned node is
// a no-op.
func (r *RGA) Apply(op *pb.Op) error {
	switch k := op.GetKind().(type) {
	case *pb.Op_Insert:
		return r.applyInsert(k.Insert)
	case *pb.Op_Delete:
		return r.applyDelete(k.Delete)
	default:
		return fmt.Errorf("crdt: empty op")
	}
}

func (r *RGA) applyInsert(in *pb.InsertOp) error {
	id := idFromProto(in.GetId())
	parent := idFromProto(in.GetParent())
	if id.IsRoot() {
		return errors.New("crdt: insert with ROOT id")
	}
	if _, exists := r.Nodes[id]; exists {
		// idempotent
		return nil
	}
	parentNode, ok := r.Nodes[parent]
	if !ok {
		// Buffer until parent arrives.
		r.Pending[parent] = append(r.Pending[parent], &pb.Op{
			Kind: &pb.Op_Insert{Insert: in},
		})
		return nil
	}
	r.observeLamport(id.Lamport)
	n := &node{ID: id, Parent: parent, Ch: in.GetCh()}
	r.Nodes[id] = n
	// RGA sibling insertion: among parent.Children, find the leftmost
	// position where the existing child has ID < new ID; insert there.
	// (Greater IDs come first.)
	insertAt := len(parentNode.Children)
	for i, sib := range parentNode.Children {
		if id.Greater(sib) {
			insertAt = i
			break
		}
	}
	parentNode.Children = append(parentNode.Children, ID{})
	copy(parentNode.Children[insertAt+1:], parentNode.Children[insertAt:])
	parentNode.Children[insertAt] = id
	// Drain any pending ops that were waiting on this id.
	r.drainPending(id)
	return nil
}

func (r *RGA) applyDelete(d *pb.DeleteOp) error {
	target := idFromProto(d.GetTarget())
	if target.IsRoot() {
		return errors.New("crdt: cannot delete ROOT")
	}
	n, ok := r.Nodes[target]
	if !ok {
		r.Pending[target] = append(r.Pending[target], &pb.Op{
			Kind: &pb.Op_Delete{Delete: d},
		})
		return nil
	}
	n.Tomb = true
	return nil
}

func (r *RGA) drainPending(arrived ID) {
	queue := r.Pending[arrived]
	delete(r.Pending, arrived)
	for _, op := range queue {
		// best-effort; if it re-buffers, that's fine
		_ = r.Apply(op)
	}
}

// Materialize walks the tree in-order skipping tombstones.
func (r *RGA) Materialize() string {
	var b strings.Builder
	r.walk(ID{}, &b)
	return b.String()
}

func (r *RGA) walk(start ID, b *strings.Builder) {
	n := r.Nodes[start]
	if n == nil {
		return
	}
	if !start.IsRoot() && !n.Tomb {
		b.WriteString(n.Ch)
	}
	for _, ch := range n.Children {
		r.walk(ch, b)
	}
}

// VisibleIDs returns the IDs of non-tombstoned nodes in materialization order.
// Useful for clients that need character-id-anchored cursor positions.
func (r *RGA) VisibleIDs() []ID {
	out := make([]ID, 0, len(r.Nodes))
	r.collectVisible(ID{}, &out)
	return out
}

func (r *RGA) collectVisible(start ID, out *[]ID) {
	n := r.Nodes[start]
	if n == nil {
		return
	}
	if !start.IsRoot() && !n.Tomb {
		*out = append(*out, start)
	}
	for _, ch := range n.Children {
		r.collectVisible(ch, out)
	}
}

// SnapshotPayload is the wire/disk shape for an RGA snapshot. JSON-encoded so
// both the Go server and the TypeScript client can decode it identically and
// rebuild the same id-keyed graph.
type SnapshotPayload struct {
	Lamport uint64         `json:"lamport"`
	Nodes   []SnapshotNode `json:"nodes"`
}

// SnapshotNode is one entry in a snapshot. ChildrenJSON is a flat slice of
// IDs in materialization order under Parent — exactly what the in-memory
// `node.Children` field holds.
type SnapshotNode struct {
	ID       ID     `json:"id"`
	Parent   ID     `json:"parent"`
	Ch       string `json:"ch"`
	Tomb     bool   `json:"tomb"`
	Children []ID   `json:"children"`
}

// Snapshot serializes the RGA state to JSON bytes. Pending ops are not
// included — server-side snapshots are taken when there are no pending ops
// anyway, and clients reconstruct from the snapshot's authoritative state.
func (r *RGA) Snapshot() ([]byte, error) {
	payload := SnapshotPayload{
		Lamport: r.Lamport,
		Nodes:   make([]SnapshotNode, 0, len(r.Nodes)),
	}
	for id, n := range r.Nodes {
		if id.IsRoot() {
			continue // root is implicit on load
		}
		payload.Nodes = append(payload.Nodes, SnapshotNode{
			ID: id, Parent: n.Parent, Ch: n.Ch, Tomb: n.Tomb, Children: append([]ID(nil), n.Children...),
		})
	}
	// Also persist the root's children so we can restore head order.
	root := r.Nodes[ID{}]
	if root != nil {
		payload.Nodes = append(payload.Nodes, SnapshotNode{
			ID: ID{}, Parent: ID{}, Ch: "", Tomb: false, Children: append([]ID(nil), root.Children...),
		})
	}
	return json.Marshal(payload)
}

// Load replaces r's state with the JSON-encoded snapshot in data. The site
// identifier is preserved (the loading replica keeps its own site).
func (r *RGA) Load(data []byte) error {
	var payload SnapshotPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return err
	}
	r.Lamport = payload.Lamport
	r.Nodes = make(map[ID]*node, len(payload.Nodes)+1)
	r.Nodes[ID{}] = &node{ID: ID{}, Parent: ID{}}
	for _, nw := range payload.Nodes {
		r.Nodes[nw.ID] = &node{
			ID: nw.ID, Parent: nw.Parent, Ch: nw.Ch, Tomb: nw.Tomb,
			Children: append([]ID(nil), nw.Children...),
		}
	}
	r.Pending = map[ID][]*pb.Op{}
	return nil
}
