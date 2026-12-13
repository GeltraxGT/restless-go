// Command restless-demo is a task-board client for the Restless demo
// server: cd restless && npm run demo, then go run ./cmd/restless-demo.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	restless "github.com/GeltraxGT/restless-go"
)

func board(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func main() {
	url := flag.String("url", "ws://127.0.0.1:4731/restless", "server url")
	token := flag.String("token", "demo", "auth token")
	title := flag.String("title", "From Go", "task title to create")
	flag.Parse()
	ctx := context.Background()

	c := restless.NewClient(*url, restless.WithToken(*token), restless.WithReconnect(false))
	defer c.Close()
	sub, err := c.Live("tasks", nil, func(v any) { fmt.Println("board:", board(v)) })
	if err != nil {
		log.Fatal(err)
	}
	if err := c.Connect(ctx); err != nil {
		log.Fatal(err)
	}
	fmt.Println("connected, resumed:", c.Resumed())
	time.Sleep(100 * time.Millisecond)

	ack, err := c.Call(ctx, "create", map[string]any{"title": *title})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("create ack:", board(ack))
	time.Sleep(100 * time.Millisecond)
	if !strings.Contains(board(sub.Value()), *title) {
		log.Fatalf("replica missing %q: %s", *title, board(sub.Value()))
	}

	// Offline queue + resume.
	c.Disconnect()
	offlineTitle := *title + " (offline)"
	done := make(chan error, 1)
	go func() {
		_, err := c.Call(ctx, "create", map[string]any{"title": offlineTitle})
		done <- err
	}()
	time.Sleep(100 * time.Millisecond)
	fmt.Println("queued offline:", offlineTitle)
	if err := c.Connect(ctx); err != nil {
		log.Fatal(err)
	}
	fmt.Println("reconnected, resumed:", c.Resumed())
	if err := <-done; err != nil {
		log.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if n := strings.Count(board(sub.Value()), offlineTitle); n != 1 {
		log.Fatalf("offline task count %d, want exactly 1: %s", n, board(sub.Value()))
	}
	if rtt, err := c.Ping(ctx); err == nil {
		fmt.Println("ping rtt:", rtt)
	}
	fmt.Println("GO DEMO PASS")
}
