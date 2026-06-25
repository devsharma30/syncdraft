// Package store defines the persistence interface for SyncDraft and ships
// two backends:
//
//   - mongoStore (mongo.go): production, MongoDB-backed
//   - fileStore  (file.go):  fallback, local JSON files (no external deps)
//
// The hub depends only on the Store interface; main.go selects the backend at
// startup based on configuration.
package store

import (
	"context"

	pb "github.com/devsharma30/syncdraft/server/gen"
)

// Store is the persistence contract.
type Store interface {
	LoadSnapshot(ctx context.Context, docID string) (*SnapshotDoc, error)
	WriteSnapshot(ctx context.Context, docID string, state []byte, text string, lamport uint64, upToSeq int64) error
	AppendOp(ctx context.Context, docID string, op *pb.Op) (int64, error)
	ReplayOps(ctx context.Context, docID string, afterSeq int64) ([]*pb.Op, error)
	DropDoc(ctx context.Context, docID string) error
	Close(ctx context.Context) error
}
