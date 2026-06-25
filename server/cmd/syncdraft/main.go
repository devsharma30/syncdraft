// Command syncdraft is the SyncDraft WebSocket server.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	pb "github.com/devsharma30/syncdraft/server/gen"
	"github.com/devsharma30/syncdraft/server/internal/hub"
	"github.com/devsharma30/syncdraft/server/internal/store"
)

// wsReadLimit caps a single inbound WebSocket frame at 64 KiB. A grapheme
// fits in <= 4 bytes UTF-8 + a few combining marks; 64 KiB is generous and
// blocks bulk-insert DoS.
const wsReadLimit = 64 * 1024

// maxDocIDLen is the upper bound on a client-supplied doc ID. Caps file
// names, BSON keys, and room map cardinality.
const maxDocIDLen = 64

// maxInsertChLen caps the InsertOp.ch field. One grapheme cluster is rarely
// over 32 bytes UTF-8.
const maxInsertChLen = 64

func main() {
	addr := envDefault("SYNCDRAFT_ADDR", ":8080")
	backend := envDefault("SYNCDRAFT_STORE", "file") // "file" | "mongo"
	mongoURI := envDefault("MONGO_URI", "mongodb://localhost:27017")
	dataDir := envDefault("SYNCDRAFT_DATA_DIR", "./data")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var st store.Store
	switch backend {
	case "mongo":
		connectCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		ms, err := store.ConnectMongo(connectCtx, mongoURI)
		if err != nil {
			log.Fatalf("mongo connect: %v", err)
		}
		st = ms
	case "file":
		fs, err := store.OpenFileStore(dataDir)
		if err != nil {
			log.Fatalf("file store open: %v", err)
		}
		st = fs
		log.Printf("using file-backed store at %s (set SYNCDRAFT_STORE=mongo to use Mongo)", dataDir)
	default:
		log.Fatalf("unknown SYNCDRAFT_STORE=%q (want 'file' or 'mongo')", backend)
	}
	defer func() {
		ctx2, c2 := context.WithTimeout(context.Background(), 5*time.Second)
		defer c2()
		_ = st.Close(ctx2)
	}()

	h := hub.New(st, 200)
	defer h.Shutdown()

	originPatterns := parseOriginPatterns(os.Getenv("SYNCDRAFT_ALLOWED_ORIGINS"))
	if len(originPatterns) == 1 && originPatterns[0] == "*" {
		log.Printf("WARNING: SYNCDRAFT_ALLOWED_ORIGINS=* — every origin can connect. Demo only.")
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/ws", wsHandler(h, originPatterns))

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("syncdraft listening on %s", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("listen: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down")
	shutdownCtx, c := context.WithTimeout(context.Background(), 5*time.Second)
	defer c()
	_ = srv.Shutdown(shutdownCtx)
}

func envDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// wsConn adapts a coder/websocket.Conn to hub.Conn. Send uses
// context.Background() because broadcasts happen from the room goroutine,
// not the HTTP request goroutine, so the request context's lifetime is
// irrelevant.
type wsConn struct {
	id string
	ws *websocket.Conn
}

func (c *wsConn) Send(frame *pb.ServerFrame) error {
	bin, err := proto.Marshal(frame)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c.ws.Write(ctx, websocket.MessageBinary, bin)
}

func (c *wsConn) Close() error {
	return c.ws.Close(websocket.StatusNormalClosure, "")
}

func (c *wsConn) ID() string { return c.id }

func wsHandler(h *hub.Hub, originPatterns []string) http.HandlerFunc {
	var seq atomic.Int64
	return func(w http.ResponseWriter, r *http.Request) {
		ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			OriginPatterns: originPatterns,
		})
		if err != nil {
			log.Printf("ws accept: %v", err)
			return
		}
		ws.SetReadLimit(wsReadLimit)
		defer ws.CloseNow()

		ctx := r.Context()
		conn := &wsConn{
			id: "conn-" + strconv.FormatInt(seq.Add(1), 10),
			ws: ws,
		}

		// First frame must be ClientHello.
		_, helloBin, err := ws.Read(ctx)
		if err != nil {
			log.Printf("ws read hello: %v", err)
			return
		}
		var hello pb.ClientFrame
		if err := proto.Unmarshal(helloBin, &hello); err != nil {
			log.Printf("ws unmarshal hello: %v", err)
			return
		}
		h2 := hello.GetHello()
		if h2 == nil {
			log.Printf("ws first frame must be ClientHello")
			return
		}
		docID := h2.GetDocId()
		if docID == "" {
			docID = "default"
		}
		if !validDocID(docID) {
			log.Printf("ws rejecting docID %q (invalid)", docID)
			return
		}

		leave, err := h.Join(ctx, docID, conn)
		if err != nil {
			log.Printf("ws join %s: %v", docID, err)
			return
		}
		defer leave()

		for {
			_, bin, err := ws.Read(ctx)
			if err != nil {
				return
			}
			var cf pb.ClientFrame
			if err := proto.Unmarshal(bin, &cf); err != nil {
				log.Printf("ws unmarshal frame: %v", err)
				return
			}
			op := cf.GetOp()
			if op == nil {
				continue
			}
			if !validOp(op) {
				log.Printf("ws rejecting oversize/invalid op")
				return
			}
			if err := h.Submit(ctx, docID, op, conn.id); err != nil {
				log.Printf("ws submit: %v", err)
				return
			}
		}
	}
}

// validDocID enforces length and rejects path-traversal-prone names. The
// FileStore's sanitize() layer is defense in depth; this is the primary check.
func validDocID(id string) bool {
	if len(id) == 0 || len(id) > maxDocIDLen {
		return false
	}
	if id == "." || id == ".." {
		return false
	}
	return true
}

// validOp rejects ops whose ch field exceeds maxInsertChLen.
func validOp(op *pb.Op) bool {
	if ins := op.GetInsert(); ins != nil {
		return len(ins.GetCh()) <= maxInsertChLen
	}
	return true
}

func parseOriginPatterns(env string) []string {
	if env == "" {
		return []string{"localhost:*", "127.0.0.1:*", "[::1]:*"}
	}
	parts := strings.Split(env, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
