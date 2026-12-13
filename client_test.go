package restless

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// fakeServer implements just enough of SPEC.md to test the client:
// hello/welcome (piggyback snapshots), subscribe, diffs on action,
// ack, error, ping/pong, resume replay, idempotency dedupe.
type fakeServer struct {
	mu       sync.Mutex
	count    int
	seq      float64
	buffer   []frame
	seenKeys map[string]any
	ran      int
	sessions map[string]bool
	conns    map[*websocket.Conn]bool
}

func newFakeServer(t *testing.T) (*fakeServer, string) {
	fs := &fakeServer{seenKeys: map[string]any{}, sessions: map[string]bool{}, conns: map[*websocket.Conn]bool{}}
	srv := httptest.NewServer(http.HandlerFunc(fs.handle))
	t.Cleanup(srv.Close)
	return fs, "ws" + strings.TrimPrefix(srv.URL, "http") + "/restless"
}

func (fs *fakeServer) nextSeq() float64 { fs.seq++; return fs.seq }

func (fs *fakeServer) handle(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	conn.SetReadLimit(-1)
	fs.mu.Lock()
	fs.conns[conn] = true
	fs.mu.Unlock()
	defer func() {
		fs.mu.Lock()
		delete(fs.conns, conn)
		fs.mu.Unlock()
		conn.CloseNow()
	}()
	ctx := context.Background()
	var subs []string
	for {
		_, b, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var f frame
		if json.Unmarshal(b, &f) != nil {
			continue
		}
		fs.mu.Lock()
		switch f["type"] {
		case "hello":
			if f["token"] == "bad" {
				writeJSON(conn, frame{"type": "error", "code": "unauthorized", "message": "no"})
				fs.mu.Unlock()
				conn.Close(websocket.StatusCode(4401), "unauthorized")
				return
			}
			sid, _ := f["sessionId"].(string)
			resumed := sid != "" && fs.sessions[sid]
			if !resumed {
				sid = "sess-1"
				fs.sessions[sid] = true
				fs.seq = 0
				fs.buffer = nil
			}
			welcome := frame{"type": "welcome", "sessionId": sid, "seq": fs.seq,
				"resumed": resumed, "resumeToken": "rt-1"}
			if arr, ok := f["subscriptions"].([]any); ok {
				var snaps []any
				for _, raw := range arr {
					m := raw.(map[string]any)
					subs = append(subs, m["id"].(string))
					if !resumed {
						snap := frame{"type": "snapshot", "id": m["id"], "query": m["query"],
							"args": frame{}, "data": frame{"count": float64(fs.count)}, "seq": fs.nextSeq()}
						fs.buffer = append(fs.buffer, snap)
						snaps = append(snaps, snap)
					}
				}
				welcome["snapshots"] = snaps
				welcome["seq"] = fs.seq
			}
			writeJSON(conn, welcome)
			if resumed {
				last, _ := f["lastSeq"].(float64)
				for _, bf := range fs.buffer {
					if bf["seq"].(float64) > last {
						writeJSON(conn, bf)
					}
				}
			}
		case "subscribe":
			subs = append(subs, f["id"].(string))
			snap := frame{"type": "snapshot", "id": f["id"], "query": f["query"],
				"args": frame{}, "data": frame{"count": float64(fs.count)}, "seq": fs.nextSeq()}
			fs.buffer = append(fs.buffer, snap)
			writeJSON(conn, snap)
		case "action":
			key := f["idempotencyKey"].(string)
			if prev, ok := fs.seenKeys[key]; ok {
				writeJSON(conn, frame{"type": "ack", "id": f["id"], "result": prev, "seq": fs.nextSeq()})
				break
			}
			if f["name"] == "fail" {
				writeJSON(conn, frame{"type": "error", "id": f["id"], "code": "conflict", "message": "boom"})
				break
			}
			fs.ran++
			fs.count++
			result := frame{"count": float64(fs.count)}
			fs.seenKeys[key] = result
			for _, id := range subs {
				diff := frame{"type": "diff", "id": id, "seq": fs.nextSeq(),
					"patch": []any{frame{"op": "set", "path": []any{"count"}, "value": float64(fs.count)}}}
				fs.buffer = append(fs.buffer, diff)
				for c := range fs.conns {
					writeJSON(c, diff)
				}
			}
			ack := frame{"type": "ack", "id": f["id"], "result": result, "seq": fs.nextSeq()}
			fs.buffer = append(fs.buffer, ack)
			writeJSON(conn, ack)
		case "ping":
			writeJSON(conn, frame{"type": "pong", "t": f["t"]})
		}
		fs.mu.Unlock()
	}
}

func writeJSON(conn *websocket.Conn, f frame) {
	b, _ := json.Marshal(f)
	_ = conn.Write(context.Background(), websocket.MessageText, b)
}

func waitValue(t *testing.T, sub *Subscription, want float64) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if v, ok := sub.Value().(map[string]any); ok && v["count"] == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("replica never reached count=%v, got %v", want, sub.Value())
}

func TestClientFlowOfflineResume(t *testing.T) {
	fs, url := newFakeServer(t)
	ctx := context.Background()
	c := NewClient(url, WithToken("good"), WithReconnect(false))
	defer c.Close()
	sub, err := c.Live("counter", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	waitValue(t, sub, 0)

	ack, err := c.Call(ctx, "increment", nil)
	if err != nil {
		t.Fatal(err)
	}
	if ack.(map[string]any)["count"] != float64(1) {
		t.Fatalf("ack %v", ack)
	}
	waitValue(t, sub, 1)

	if _, err := c.Call(ctx, "fail", nil); err == nil {
		t.Fatal("expected conflict error")
	} else if e, ok := err.(*Error); !ok || e.Code != "conflict" {
		t.Fatalf("wrong error %v", err)
	}

	if rtt, err := c.Ping(ctx); err != nil || rtt < 0 {
		t.Fatalf("ping %v %v", rtt, err)
	}

	// Offline: queue an action, another client increments meanwhile.
	c.Disconnect()
	queued := make(chan any, 1)
	go func() {
		v, err := c.Call(ctx, "increment", nil)
		if err != nil {
			t.Error(err)
		}
		queued <- v
	}()
	time.Sleep(50 * time.Millisecond)

	other := NewClient(url, WithToken("good"), WithReconnect(false))
	defer other.Close()
	if err := other.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := other.Call(ctx, "increment", nil); err != nil {
		t.Fatal(err)
	}

	// Reconnect: resume replays missed diff, outbox flushes once.
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if !c.Resumed() {
		t.Fatal("expected resumed session")
	}
	select {
	case v := <-queued:
		if v.(map[string]any)["count"] != float64(3) {
			t.Fatalf("queued ack %v", v)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("queued action never acked")
	}
	waitValue(t, sub, 3)
	fs.mu.Lock()
	ran := fs.ran
	fs.mu.Unlock()
	if ran != 3 {
		t.Fatalf("handler ran %d times, want 3 (exactly-once)", ran)
	}
}

func TestClientUnauthorizedFatal(t *testing.T) {
	_, url := newFakeServer(t)
	c := NewClient(url, WithToken("bad"))
	defer c.Close()
	err := c.Connect(context.Background())
	e, ok := err.(*Error)
	if !ok || e.Code != "unauthorized" {
		t.Fatalf("want unauthorized *Error, got %v", err)
	}
}
