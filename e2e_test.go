//go:build e2e

package restless

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

// E2E proof against the reference Node demo server
// (cd restless && npm run demo). Run: go test -tags e2e -run TestE2E -v
func TestE2E(t *testing.T) {
	url := os.Getenv("RESTLESS_E2E_URL")
	if url == "" {
		url = "ws://127.0.0.1:4731/restless"
	}
	ctx := context.Background()
	uniq := randomKey()[:8]
	titleA := "go-e2e-a-" + uniq
	titleB := "go-e2e-b-" + uniq
	titleOff := "go-e2e-offline-" + uniq

	a := NewClient(url, WithToken("demo"), WithReconnect(false))
	defer a.Close()
	subA, err := a.Live("tasks", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Connect(ctx); err != nil {
		t.Fatalf("connect A (is the demo server running?): %v", err)
	}
	waitContains(t, subA, `"tasks"`, 1)

	b := NewClient(url, WithToken("demo"), WithReconnect(false))
	defer b.Close()
	if err := b.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	// Live diff from another client.
	if _, err := b.Call(ctx, "create", map[string]any{"title": titleB}); err != nil {
		t.Fatal(err)
	}
	waitContains(t, subA, titleB, 1)
	// Action roundtrip.
	if _, err := a.Call(ctx, "create", map[string]any{"title": titleA}); err != nil {
		t.Fatal(err)
	}
	waitContains(t, subA, titleA, 1)

	// Disconnect, miss a change, resume replays it.
	a.Disconnect()
	titleMissed := "go-e2e-missed-" + uniq
	if _, err := b.Call(ctx, "create", map[string]any{"title": titleMissed}); err != nil {
		t.Fatal(err)
	}
	// Queue offline while disconnected.
	done := make(chan error, 1)
	go func() {
		_, err := a.Call(ctx, "create", map[string]any{"title": titleOff})
		done <- err
	}()
	time.Sleep(100 * time.Millisecond)
	if err := a.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if !a.Resumed() {
		t.Fatal("expected resumed=true after disconnect")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	waitContains(t, subA, titleMissed, 1)
	waitContains(t, subA, titleOff, 1) // exactly once
	if rtt, err := a.Ping(ctx); err != nil || rtt < 0 {
		t.Fatalf("ping: %v %v", rtt, err)
	}
	t.Logf("E2E PASS titles=%s,%s,%s,%s", titleA, titleB, titleMissed, titleOff)
}

func waitContains(t *testing.T, sub *Subscription, needle string, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		b, _ := json.Marshal(sub.Value())
		if strings.Count(string(b), needle) == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	b, _ := json.Marshal(sub.Value())
	t.Fatalf("replica count of %q != %d: %s", needle, want, b)
}
