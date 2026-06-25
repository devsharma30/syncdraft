// Package store persists per-document RGA snapshots and an append-only op log
// to MongoDB.
package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	pb "github.com/devsharma30/syncdraft/server/gen"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"google.golang.org/protobuf/proto"
)

// MongoStore is a MongoDB-backed Store.
type MongoStore struct {
	client    *mongo.Client
	snapshots *mongo.Collection
	oplog     *mongo.Collection
}

// SnapshotDoc is the on-disk shape for a doc's latest snapshot.
type SnapshotDoc struct {
	DocID     string    `bson:"_id"`
	State     []byte    `bson:"state"`
	Text      string    `bson:"text"`
	Lamport   uint64    `bson:"lamport"`
	UpToSeq   int64     `bson:"up_to_seq"`
	UpdatedAt time.Time `bson:"updated_at"`
}

// OpDoc is an op-log entry. Seq is a per-doc monotonic sequence assigned at
// write time using a $inc-on-counter trick.
type OpDoc struct {
	ID       primitive.ObjectID `bson:"_id,omitempty"`
	DocID    string             `bson:"doc_id"`
	Seq      int64              `bson:"seq"`
	Lamport  uint64             `bson:"lamport"`
	Site     string             `bson:"site"`
	OpBinary []byte             `bson:"op"` // marshaled pb.Op
}

// ConnectMongo opens a Mongo connection and ensures indexes.
func ConnectMongo(ctx context.Context, uri string) (*MongoStore, error) {
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(uri))
	if err != nil {
		return nil, err
	}
	if err := client.Ping(ctx, nil); err != nil {
		return nil, err
	}
	db := client.Database("syncdraft")
	s := &MongoStore{
		client:    client,
		snapshots: db.Collection("snapshots"),
		oplog:     db.Collection("oplog"),
	}
	if err := s.ensureIndexes(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *MongoStore) ensureIndexes(ctx context.Context) error {
	_, err := s.oplog.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "doc_id", Value: 1}, {Key: "seq", Value: 1}},
		Options: options.Index().
			SetUnique(true).
			SetName("doc_seq_unique"),
	})
	return err
}

// Close releases the Mongo connection.
func (s *MongoStore) Close(ctx context.Context) error {
	if s == nil || s.client == nil {
		return nil
	}
	return s.client.Disconnect(ctx)
}

// LoadSnapshot returns the latest snapshot for docID, or (nil, nil) if none.
func (s *MongoStore) LoadSnapshot(ctx context.Context, docID string) (*SnapshotDoc, error) {
	var snap SnapshotDoc
	err := s.snapshots.FindOne(ctx, bson.M{"_id": docID}).Decode(&snap)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &snap, nil
}

// WriteSnapshot upserts a snapshot for docID at the given lamport / seq.
func (s *MongoStore) WriteSnapshot(ctx context.Context, docID string, state []byte, text string, lamport uint64, upToSeq int64) error {
	_, err := s.snapshots.UpdateOne(ctx,
		bson.M{"_id": docID},
		bson.M{"$set": SnapshotDoc{
			DocID:     docID,
			State:     state,
			Text:      text,
			Lamport:   lamport,
			UpToSeq:   upToSeq,
			UpdatedAt: time.Now().UTC(),
		}},
		options.Update().SetUpsert(true),
	)
	return err
}

// AppendOp marshals op and appends it to the doc's oplog. Returns the
// assigned sequence number.
func (s *MongoStore) AppendOp(ctx context.Context, docID string, op *pb.Op) (int64, error) {
	bin, err := proto.Marshal(op)
	if err != nil {
		return 0, err
	}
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

	seq, err := s.nextSeq(ctx, docID)
	if err != nil {
		return 0, err
	}
	doc := OpDoc{
		DocID:    docID,
		Seq:      seq,
		Lamport:  lamport,
		Site:     site,
		OpBinary: bin,
	}
	if _, err := s.oplog.InsertOne(ctx, doc); err != nil {
		return 0, err
	}
	return seq, nil
}

// nextSeq returns the next sequence number for docID. We compute it as
// (max(seq) for docID) + 1. For a single-server setup this is fine; for
// multi-writer we'd need a counter collection. Out of scope.
func (s *MongoStore) nextSeq(ctx context.Context, docID string) (int64, error) {
	opts := options.FindOne().SetSort(bson.D{{Key: "seq", Value: -1}})
	var doc OpDoc
	err := s.oplog.FindOne(ctx, bson.M{"doc_id": docID}, opts).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return 1, nil
	}
	if err != nil {
		return 0, err
	}
	return doc.Seq + 1, nil
}

// ReplayOps returns all ops for docID with seq > afterSeq, in seq order.
func (s *MongoStore) ReplayOps(ctx context.Context, docID string, afterSeq int64) ([]*pb.Op, error) {
	cur, err := s.oplog.Find(ctx,
		bson.M{"doc_id": docID, "seq": bson.M{"$gt": afterSeq}},
		options.Find().SetSort(bson.D{{Key: "seq", Value: 1}}),
	)
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)

	var ops []*pb.Op
	for cur.Next(ctx) {
		var od OpDoc
		if err := cur.Decode(&od); err != nil {
			return nil, err
		}
		var op pb.Op
		if err := proto.Unmarshal(od.OpBinary, &op); err != nil {
			return nil, fmt.Errorf("unmarshal op seq=%d: %w", od.Seq, err)
		}
		ops = append(ops, &op)
	}
	return ops, cur.Err()
}

// DropDoc removes all snapshots and ops for docID. Test helper.
func (s *MongoStore) DropDoc(ctx context.Context, docID string) error {
	if _, err := s.snapshots.DeleteOne(ctx, bson.M{"_id": docID}); err != nil {
		return err
	}
	_, err := s.oplog.DeleteMany(ctx, bson.M{"doc_id": docID})
	return err
}
