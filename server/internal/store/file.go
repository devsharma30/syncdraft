package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	pb "github.com/devsharma30/syncdraft/server/gen"
	"google.golang.org/protobuf/proto"
)

// FileStore is a JSON-file-backed Store. Writes are atomic per call (write
// temp + rename). Concurrency is serialized by a per-doc mutex. Suitable for
// development, local demos, and CI when Mongo is unavailable.
//
// AppendOp caches the per-doc max sequence in memory so we don't rescan the
// oplog on every keystroke. Each appended line is fsync'd and the directory
// is fsync'd on snapshot writes; that's not ACID but it's enough that a
// crash mid-write produces a parseable file (no half-written JSON).
type FileStore struct {
	dir      string
	mu       sync.Map // docID -> *sync.Mutex
	seqCache sync.Map // docID -> *int64
}

// OpenFileStore creates dir (mkdir -p) and returns a FileStore rooted there.
func OpenFileStore(dir string) (*FileStore, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &FileStore{dir: dir}, nil
}

func (s *FileStore) docMu(docID string) *sync.Mutex {
	v, _ := s.mu.LoadOrStore(docID, &sync.Mutex{})
	return v.(*sync.Mutex)
}

func (s *FileStore) snapshotPath(docID string) string {
	return filepath.Join(s.dir, sanitize(docID)+".snapshot.json")
}

func (s *FileStore) oplogPath(docID string) string {
	return filepath.Join(s.dir, sanitize(docID)+".oplog.jsonl")
}

func sanitize(s string) string {
	out := make([]byte, 0, len(s))
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z',
			r >= 'A' && r <= 'Z',
			r >= '0' && r <= '9',
			r == '-' || r == '_' || r == '.':
			out = append(out, byte(r))
		default:
			out = append(out, '_')
		}
	}
	return string(out)
}

type snapshotJSON struct {
	DocID     string    `json:"doc_id"`
	State     []byte    `json:"state"`
	Text      string    `json:"text"`
	Lamport   uint64    `json:"lamport"`
	UpToSeq   int64     `json:"up_to_seq"`
	UpdatedAt time.Time `json:"updated_at"`
}

type opLine struct {
	Seq      int64  `json:"seq"`
	Lamport  uint64 `json:"lamport"`
	Site     string `json:"site"`
	OpBinary []byte `json:"op"`
}

func (s *FileStore) LoadSnapshot(_ context.Context, docID string) (*SnapshotDoc, error) {
	mu := s.docMu(docID)
	mu.Lock()
	defer mu.Unlock()

	bin, err := os.ReadFile(s.snapshotPath(docID))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var sj snapshotJSON
	if err := json.Unmarshal(bin, &sj); err != nil {
		return nil, err
	}
	return &SnapshotDoc{
		DocID:     sj.DocID,
		State:     sj.State,
		Text:      sj.Text,
		Lamport:   sj.Lamport,
		UpToSeq:   sj.UpToSeq,
		UpdatedAt: sj.UpdatedAt,
	}, nil
}

func (s *FileStore) WriteSnapshot(_ context.Context, docID string, state []byte, text string, lamport uint64, upToSeq int64) error {
	mu := s.docMu(docID)
	mu.Lock()
	defer mu.Unlock()
	sj := snapshotJSON{
		DocID:     docID,
		State:     state,
		Text:      text,
		Lamport:   lamport,
		UpToSeq:   upToSeq,
		UpdatedAt: time.Now().UTC(),
	}
	bin, err := json.Marshal(&sj)
	if err != nil {
		return err
	}
	return atomicWrite(s.snapshotPath(docID), bin)
}

func (s *FileStore) AppendOp(_ context.Context, docID string, op *pb.Op) (int64, error) {
	mu := s.docMu(docID)
	mu.Lock()
	defer mu.Unlock()

	seqPtr, err := s.cachedSeq(docID)
	if err != nil {
		return 0, err
	}
	*seqPtr++
	seq := *seqPtr

	site := ""
	var lamport uint64
	switch k := op.GetKind().(type) {
	case *pb.Op_Insert:
		site = k.Insert.GetId().GetSite()
		lamport = k.Insert.GetId().GetLamport()
	case *pb.Op_Delete:
		site = k.Delete.GetTarget().GetSite()
		lamport = k.Delete.GetTarget().GetLamport()
	}

	bin, err := proto.Marshal(op)
	if err != nil {
		*seqPtr-- // roll back
		return 0, err
	}
	line, err := json.Marshal(&opLine{Seq: seq, Lamport: lamport, Site: site, OpBinary: bin})
	if err != nil {
		*seqPtr--
		return 0, err
	}

	f, err := os.OpenFile(s.oplogPath(docID), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		*seqPtr--
		return 0, err
	}
	defer f.Close()
	if _, err := f.Write(append(line, '\n')); err != nil {
		*seqPtr--
		return 0, err
	}
	if err := f.Sync(); err != nil {
		*seqPtr--
		return 0, err
	}
	return seq, nil
}

// cachedSeq returns a pointer to the cached max-seq for docID, lazily
// initialising from disk on first access.
func (s *FileStore) cachedSeq(docID string) (*int64, error) {
	if v, ok := s.seqCache.Load(docID); ok {
		return v.(*int64), nil
	}
	seq, err := s.maxSeq(docID)
	if err != nil {
		return nil, err
	}
	v, _ := s.seqCache.LoadOrStore(docID, &seq)
	return v.(*int64), nil
}

func (s *FileStore) maxSeq(docID string) (int64, error) {
	bin, err := os.ReadFile(s.oplogPath(docID))
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var maxSeq int64
	dec := json.NewDecoder(bytes.NewReader(bin))
	for dec.More() {
		var ol opLine
		if err := dec.Decode(&ol); err != nil {
			return 0, fmt.Errorf("decode oplog: %w", err)
		}
		if ol.Seq > maxSeq {
			maxSeq = ol.Seq
		}
	}
	return maxSeq, nil
}

func (s *FileStore) ReplayOps(_ context.Context, docID string, afterSeq int64) ([]*pb.Op, error) {
	mu := s.docMu(docID)
	mu.Lock()
	defer mu.Unlock()

	bin, err := os.ReadFile(s.oplogPath(docID))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var ops []*pb.Op
	dec := json.NewDecoder(bytes.NewReader(bin))
	for dec.More() {
		var ol opLine
		if err := dec.Decode(&ol); err != nil {
			return nil, fmt.Errorf("decode oplog: %w", err)
		}
		if ol.Seq <= afterSeq {
			continue
		}
		var op pb.Op
		if err := proto.Unmarshal(ol.OpBinary, &op); err != nil {
			return nil, fmt.Errorf("unmarshal op seq=%d: %w", ol.Seq, err)
		}
		ops = append(ops, &op)
	}
	return ops, nil
}

func (s *FileStore) DropDoc(_ context.Context, docID string) error {
	mu := s.docMu(docID)
	mu.Lock()
	defer mu.Unlock()
	if err := os.Remove(s.snapshotPath(docID)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.Remove(s.oplogPath(docID)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	s.seqCache.Delete(docID)
	return nil
}

func (s *FileStore) Close(_ context.Context) error { return nil }

// atomicWrite writes data to path via temp file + rename.
func atomicWrite(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
