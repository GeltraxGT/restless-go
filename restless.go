// Package restless is a Go client for the Restless protocol v1:
// subscribe to state, receive diffs, write with idempotent actions.
// No REST, no cache, no polling.
//
// Implemented from SPEC.md and docs/languages/go.md in
// github.com/GeltraxGT/restless (the stranger test), not ported from
// the TypeScript client.
//
//	client := restless.NewClient("wss://example.com/restless", restless.WithToken(token))
//	sub, _ := client.Live("tasks", nil, func(board any) { render(board) })
//	_ = sub
//	if err := client.Connect(ctx); err != nil { log.Fatal(err) }
//	ack, err := client.Call(ctx, "create", map[string]any{"title": "Ship it"})
//
// Concurrency: all methods are safe for concurrent use. Callbacks run
// on the read goroutine — keep them fast or hand off to a channel
// (Subscription.Updates). Replica values handed out are deep copies.
package restless

import (
	"bytes"
	"compress/zlib"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// Error is a protocol error frame (SPEC.md: Error codes).
type Error struct {
	Code    string
	Message string
	ID      string // request id, empty for connection-level errors
}

func (e *Error) Error() string {
	if e.ID != "" {
		return fmt.Sprintf("restless: %s: %s (id %s)", e.Code, e.Message, e.ID)
	}
	return fmt.Sprintf("restless: %s: %s", e.Code, e.Message)
}

type frame map[string]any

type pendingCall struct {
	frame map[string]any
	done  chan callResult
}
type callResult struct {
	value any
	err   error
}

// Subscription is one live query replica.
type Subscription struct {
	ID    string
	Query string

	client  *Client
	args    any
	cb      func(any)
	updates chan any

	mu       sync.Mutex
	value    any
	hasValue bool
	closed   bool
}

// Value returns a deep copy of the current replica (nil before the
// first snapshot).
func (s *Subscription) Value() any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return deepCopy(s.value)
}

// Updates delivers each new replica (deep copy). The channel is
// buffered; a slow consumer drops intermediate states, latest wins —
// live queries are state, not an event log.
func (s *Subscription) Updates() <-chan any { return s.updates }

// Close unsubscribes. Unknown/already-closed is a no-op.
func (s *Subscription) Close() {
	s.client.unsubscribe(s)
}

func (s *Subscription) emit(v any) {
	s.mu.Lock()
	s.value = v
	s.hasValue = true
	cb := s.cb
	s.mu.Unlock()
	cp := deepCopy(v)
	select {
	case s.updates <- cp:
	default:
		select {
		case <-s.updates:
		default:
		}
		select {
		case s.updates <- cp:
		default:
		}
	}
	if cb != nil {
		cb(deepCopy(v))
	}
}

// Client is one Restless session. The zero value is not usable;
// construct with NewClient.
type Client struct {
	url   string
	token string

	reconnect   bool
	backoffMin  time.Duration
	backoffMax  time.Duration
	dialOptions *websocket.DialOptions
	onState     func(connected bool, resumed bool)
	onError     func(error)

	mu          sync.Mutex
	conn        *websocket.Conn
	connected   bool
	manual      bool // Disconnect() called; no auto-reconnect until Connect
	closed      bool
	sessionID   string
	resumeToken string
	lastSeq     float64
	resumed     bool
	subs        map[string]*Subscription
	subOrder    []string
	pending     map[string]*pendingCall
	pendingOrd  []string // outbox FIFO; entries stay until ack/error
	pings       map[float64]chan struct{}
	counter     uint64

	writeMu sync.Mutex
}

// Option configures a Client.
type Option func(*Client)

// WithToken sets the opaque bearer token sent in hello.
func WithToken(token string) Option { return func(c *Client) { c.token = token } }

// WithReconnect toggles automatic reconnect with backoff (default on).
// Fatal pre-welcome errors (unauthorized, version) never reconnect.
func WithReconnect(on bool) Option { return func(c *Client) { c.reconnect = on } }

// WithBackoff sets reconnect backoff bounds (default 250ms..5s).
func WithBackoff(min, max time.Duration) Option {
	return func(c *Client) { c.backoffMin, c.backoffMax = min, max }
}

// WithDialOptions passes coder/websocket dial options (headers, TLS).
func WithDialOptions(o *websocket.DialOptions) Option {
	return func(c *Client) { c.dialOptions = o }
}

// OnState is called after each successful (re)connect and each drop.
func OnState(fn func(connected bool, resumed bool)) Option {
	return func(c *Client) { c.onState = fn }
}

// OnError receives connection-level errors and errors for restored
// outbox entries with no waiting caller.
func OnError(fn func(error)) Option { return func(c *Client) { c.onError = fn } }

// NewClient creates a client for url (ws:// or wss://, path included,
// e.g. ws://127.0.0.1:4731/restless). It does not connect; register
// Live subscriptions first so they piggyback in hello, then Connect.
func NewClient(url string, opts ...Option) *Client {
	c := &Client{
		url: url, reconnect: true,
		backoffMin: 250 * time.Millisecond, backoffMax: 5 * time.Second,
		subs: map[string]*Subscription{}, pending: map[string]*pendingCall{},
		pings: map[float64]chan struct{}{},
	}
	for _, o := range opts {
		o(c)
	}
	return c
}

func (c *Client) nextID(prefix string) string {
	c.mu.Lock()
	c.counter++
	n := c.counter
	c.mu.Unlock()
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%s%d-%s", prefix, n, hex.EncodeToString(b))
}

func randomKey() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// Live registers a live query. cb (may be nil) receives each new
// replica; Subscription.Updates is the channel alternative. Safe to
// call before Connect (piggybacked in hello) or while connected.
func (c *Client) Live(query string, args any, cb func(any)) (*Subscription, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, errors.New("restless: client closed")
	}
	sub := &Subscription{
		ID: c.nextIDLocked("s"), Query: query, client: c, args: args,
		cb: cb, updates: make(chan any, 16),
	}
	c.subs[sub.ID] = sub
	c.subOrder = append(c.subOrder, sub.ID)
	connected := c.connected
	c.mu.Unlock()
	if connected {
		if err := c.send(frame{"type": "subscribe", "id": sub.ID, "query": query, "args": args}); err != nil {
			return sub, nil // read loop / reconnect will re-subscribe
		}
	}
	return sub, nil
}

func (c *Client) nextIDLocked(prefix string) string {
	c.counter++
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%s%d-%s", prefix, c.counter, hex.EncodeToString(b))
}

func (c *Client) unsubscribe(s *Subscription) {
	c.mu.Lock()
	if _, ok := c.subs[s.ID]; !ok {
		c.mu.Unlock()
		return
	}
	delete(c.subs, s.ID)
	for i, id := range c.subOrder {
		if id == s.ID {
			c.subOrder = append(c.subOrder[:i], c.subOrder[i+1:]...)
			break
		}
	}
	connected := c.connected
	c.mu.Unlock()
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	if connected {
		_ = c.send(frame{"type": "unsubscribe", "id": s.ID})
	}
}

// Call invokes a named action and waits for its ack. The action is
// appended to the offline outbox first with a fresh idempotency key;
// if disconnected (or the connection drops) it flushes on reconnect
// with the same id and key, so the handler runs effectively once.
// ctx cancels the wait only — the queued action is not withdrawn.
func (c *Client) Call(ctx context.Context, name string, args any) (any, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, errors.New("restless: client closed")
	}
	id := c.nextIDLocked("a")
	pc := &pendingCall{
		frame: frame{"type": "action", "id": id, "name": name, "args": args,
			"idempotencyKey": randomKey()},
		done: make(chan callResult, 1),
	}
	c.pending[id] = pc
	c.pendingOrd = append(c.pendingOrd, id)
	connected := c.connected
	c.mu.Unlock()
	if connected {
		_ = c.send(pc.frame) // failure: stays in outbox for reconnect
	}
	select {
	case r := <-pc.done:
		return r.value, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Ping measures round-trip time via ping/pong (t echoed verbatim).
func (c *Client) Ping(ctx context.Context) (time.Duration, error) {
	t := float64(time.Now().UnixMilli()) + float64(time.Now().Nanosecond()%1000)/1000.0
	ch := make(chan struct{}, 1)
	c.mu.Lock()
	if !c.connected {
		c.mu.Unlock()
		return 0, errors.New("restless: not connected")
	}
	c.pings[t] = ch
	c.mu.Unlock()
	start := time.Now()
	if err := c.send(frame{"type": "ping", "t": t}); err != nil {
		c.mu.Lock()
		delete(c.pings, t)
		c.mu.Unlock()
		return 0, err
	}
	select {
	case <-ch:
		return time.Since(start), nil
	case <-ctx.Done():
		c.mu.Lock()
		delete(c.pings, t)
		c.mu.Unlock()
		return 0, ctx.Err()
	}
}

// Resumed reports whether the last successful connect resumed the
// previous session (replay) rather than starting fresh.
func (c *Client) Resumed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.resumed
}

// Connect dials, sends hello (auth + piggybacked subscriptions +
// resume identifiers), processes welcome, flushes the outbox, and
// starts the read loop. A pre-welcome unauthorized/version error is
// returned as *Error and is fatal (no auto-reconnect).
func (c *Client) Connect(ctx context.Context) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return errors.New("restless: client closed")
	}
	if c.connected {
		c.mu.Unlock()
		return nil
	}
	c.manual = false
	c.mu.Unlock()
	return c.connectOnce(ctx)
}

func (c *Client) connectOnce(ctx context.Context) error {
	conn, _, err := websocket.Dial(ctx, c.url, c.dialOptions)
	if err != nil {
		return err
	}
	conn.SetReadLimit(-1)

	c.mu.Lock()
	hello := frame{"type": "hello", "protocol": 1,
		"capabilities": frame{"piggyback": true}}
	if c.token != "" {
		hello["token"] = c.token
	}
	if c.sessionID != "" {
		hello["sessionId"] = c.sessionID
		hello["lastSeq"] = c.lastSeq
		if c.resumeToken != "" {
			hello["resumeToken"] = c.resumeToken
		}
	}
	var piggy []any
	for _, id := range c.subOrder {
		if s, ok := c.subs[id]; ok {
			piggy = append(piggy, frame{"id": s.ID, "query": s.Query, "args": s.args})
		}
	}
	if len(piggy) > 0 {
		hello["subscriptions"] = piggy
	}
	c.mu.Unlock()

	if err := writeFrame(ctx, conn, hello); err != nil {
		conn.CloseNow()
		return err
	}
	// First frame must be welcome (possibly compressed-wrapped).
	var welcome frame
	for {
		f, err := readFrame(ctx, conn)
		if err != nil {
			conn.CloseNow()
			return err
		}
		if f["type"] == "error" {
			conn.CloseNow()
			return frameError(f)
		}
		if f["type"] == "welcome" {
			welcome = f
			break
		}
		// Unknown pre-welcome frame: ignore (forward compatibility).
	}

	c.mu.Lock()
	c.conn = conn
	c.connected = true
	if sid, ok := welcome["sessionId"].(string); ok {
		c.sessionID = sid
	}
	if tok, ok := welcome["resumeToken"].(string); ok {
		c.resumeToken = tok
	}
	resumed, _ := welcome["resumed"].(bool)
	c.resumed = resumed
	if !resumed {
		// Fresh session: seq restarts; welcome.seq is the max issued.
		if seq, ok := welcome["seq"].(float64); ok {
			c.lastSeq = seq
		} else {
			c.lastSeq = 0
		}
	}
	// Collect welcome snapshots/diffs/errors to apply after unlock.
	var inner []frame
	for _, key := range []string{"snapshots", "diffs"} {
		if arr, ok := welcome[key].([]any); ok {
			for _, raw := range arr {
				if m, ok := raw.(map[string]any); ok {
					inner = append(inner, m)
				}
			}
		}
	}
	var subErrs []frame
	if arr, ok := welcome["subscriptionErrors"].([]any); ok {
		for _, raw := range arr {
			if m, ok := raw.(map[string]any); ok {
				subErrs = append(subErrs, m)
			}
		}
	}
	covered := map[string]bool{}
	for _, f := range inner {
		if id, ok := f["id"].(string); ok {
			covered[id] = true
		}
	}
	for _, f := range subErrs {
		if id, ok := f["id"].(string); ok {
			covered[id] = true
		}
	}
	// Subscriptions not covered: on resumed sessions unchanged subs
	// need nothing; on fresh sessions (or old servers without
	// piggyback) subscribe explicitly.
	var toSubscribe []*Subscription
	if !resumed {
		for _, id := range c.subOrder {
			if s, ok := c.subs[id]; ok && !covered[id] {
				toSubscribe = append(toSubscribe, s)
			}
		}
	}
	outbox := make([]frame, 0, len(c.pendingOrd))
	for _, id := range c.pendingOrd {
		if pc, ok := c.pending[id]; ok {
			outbox = append(outbox, pc.frame)
		}
	}
	onState := c.onState
	c.mu.Unlock()

	for _, f := range inner {
		c.applyDataFrame(f)
	}
	for _, f := range subErrs {
		c.reportError(frameError(f))
	}
	for _, s := range toSubscribe {
		_ = c.send(frame{"type": "subscribe", "id": s.ID, "query": s.Query, "args": s.args})
	}
	for _, f := range outbox { // flush offline queue, ids/keys unchanged
		_ = c.send(f)
	}
	if onState != nil {
		onState(true, resumed)
	}
	go c.readLoop(conn)
	return nil
}

func (c *Client) readLoop(conn *websocket.Conn) {
	for {
		f, err := readFrame(context.Background(), conn)
		if err != nil {
			break
		}
		c.handleFrame(f)
	}
	c.mu.Lock()
	if c.conn == conn {
		c.conn = nil
		c.connected = false
	}
	manual, closed, reconnect := c.manual, c.closed, c.reconnect
	onState := c.onState
	c.mu.Unlock()
	if onState != nil && !closed {
		onState(false, false)
	}
	if manual || closed || !reconnect {
		return
	}
	go c.reconnectLoop()
}

func (c *Client) reconnectLoop() {
	backoff := c.backoffMin
	for {
		time.Sleep(backoff)
		c.mu.Lock()
		stop := c.manual || c.closed || c.connected
		c.mu.Unlock()
		if stop {
			return
		}
		err := c.connectOnce(context.Background())
		if err == nil {
			return
		}
		var perr *Error
		if errors.As(err, &perr) && (perr.Code == "unauthorized" || perr.Code == "version") {
			c.reportError(err) // fatal: no further reconnect
			return
		}
		backoff *= 2
		if backoff > c.backoffMax {
			backoff = c.backoffMax
		}
	}
}

// Disconnect drops the socket but keeps session, replicas and outbox;
// no auto-reconnect until Connect. Resume replays missed frames.
func (c *Client) Disconnect() {
	c.mu.Lock()
	c.manual = true
	conn := c.conn
	c.conn = nil
	c.connected = false
	c.mu.Unlock()
	if conn != nil {
		_ = conn.Close(websocket.StatusNormalClosure, "client disconnect")
	}
}

// Close is terminal: pending calls fail, no reconnect.
func (c *Client) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	c.manual = true
	conn := c.conn
	c.conn = nil
	c.connected = false
	pending := c.pending
	c.pending = map[string]*pendingCall{}
	c.pendingOrd = nil
	c.mu.Unlock()
	for _, pc := range pending {
		pc.done <- callResult{err: errors.New("restless: client closed")}
	}
	if conn != nil {
		_ = conn.Close(websocket.StatusNormalClosure, "client closing")
	}
}

func (c *Client) send(f frame) error {
	c.mu.Lock()
	conn := c.conn
	c.mu.Unlock()
	if conn == nil {
		return errors.New("restless: not connected")
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return writeFrame(context.Background(), conn, f)
}

func writeFrame(ctx context.Context, conn *websocket.Conn, f frame) error {
	b, err := json.Marshal(f)
	if err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageText, b)
}

func readFrame(ctx context.Context, conn *websocket.Conn) (frame, error) {
	_, b, err := conn.Read(ctx)
	if err != nil {
		return nil, err
	}
	var f frame
	if err := json.Unmarshal(b, &f); err != nil {
		return frame{"type": "_unparseable"}, nil // ignore, per spec
	}
	return f, nil
}

func frameError(f frame) *Error {
	e := &Error{}
	e.Code, _ = f["code"].(string)
	e.Message, _ = f["message"].(string)
	e.ID, _ = f["id"].(string)
	return e
}

func (c *Client) reportError(err error) {
	if c.onError != nil {
		c.onError(err)
	}
}

func (c *Client) handleFrame(f frame) {
	switch f["type"] {
	case "batch":
		c.advanceSeq(f)
		if arr, ok := f["frames"].([]any); ok {
			for _, raw := range arr {
				if m, ok := raw.(map[string]any); ok {
					c.applyDataFrame(m)
				}
			}
		}
	case "compressed":
		c.advanceSeq(f)
		inner, err := unwrapCompressed(f)
		if err == nil {
			c.handleFrame(inner)
		}
	case "snapshot", "diff", "ack":
		c.applyDataFrame(f)
	case "error":
		e := frameError(f)
		if e.ID != "" && c.resolvePending(e.ID, callResult{err: e}) {
			return
		}
		c.reportError(e)
	case "pong":
		if t, ok := f["t"].(float64); ok {
			c.mu.Lock()
			ch := c.pings[t]
			delete(c.pings, t)
			c.mu.Unlock()
			if ch != nil {
				ch <- struct{}{}
			}
		}
	default:
		// Unknown server frame: ignore (forward compatibility).
	}
}

func unwrapCompressed(f frame) (frame, error) {
	data, _ := f["data"].(string)
	raw, err := base64.StdEncoding.DecodeString(data)
	if err != nil {
		return nil, err
	}
	zr, err := zlib.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	plain, err := io.ReadAll(zr)
	if err != nil {
		return nil, err
	}
	var inner frame
	err = json.Unmarshal(plain, &inner)
	return inner, err
}

func (c *Client) advanceSeq(f frame) {
	if seq, ok := f["seq"].(float64); ok {
		c.mu.Lock()
		if seq > c.lastSeq {
			c.lastSeq = seq
		}
		c.mu.Unlock()
	}
}

func (c *Client) resolvePending(id string, r callResult) bool {
	c.mu.Lock()
	pc, ok := c.pending[id]
	if ok {
		delete(c.pending, id)
		for i, pid := range c.pendingOrd {
			if pid == id {
				c.pendingOrd = append(c.pendingOrd[:i], c.pendingOrd[i+1:]...)
				break
			}
		}
	}
	c.mu.Unlock()
	if ok {
		pc.done <- r
	}
	return ok
}

func (c *Client) applyDataFrame(f frame) {
	c.advanceSeq(f)
	id, _ := f["id"].(string)
	switch f["type"] {
	case "ack":
		c.resolvePending(id, callResult{value: f["result"]})
	case "snapshot":
		c.mu.Lock()
		sub := c.subs[id]
		c.mu.Unlock()
		if sub != nil {
			sub.emit(f["data"])
		}
	case "diff":
		c.mu.Lock()
		sub := c.subs[id]
		c.mu.Unlock()
		if sub == nil {
			return
		}
		rawPatch, _ := json.Marshal(f["patch"])
		var patch []PatchOp
		if err := json.Unmarshal(rawPatch, &patch); err != nil {
			c.resubscribe(sub)
			return
		}
		sub.mu.Lock()
		cur := sub.value
		sub.mu.Unlock()
		next, err := ApplyPatch(cur, patch)
		if err != nil {
			c.resubscribe(sub) // diverged: fresh snapshot (SPEC.md)
			return
		}
		sub.emit(next)
	}
}

func (c *Client) resubscribe(s *Subscription) {
	_ = c.send(frame{"type": "subscribe", "id": s.ID, "query": s.Query, "args": s.args})
}
