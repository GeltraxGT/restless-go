# restless-go

Go client for the [Restless Protocol](https://github.com/GeltraxGT/restless) by GeltraxGT:
subscribe to state, receive diffs, write with idempotent actions.
No REST, no cache, no polling.

> **Restless Protocol by GeltraxGT.** Not affiliated with ReadMe's Restless (restless.ai).

Implemented from `SPEC.md` + `docs/languages/go.md` alone (the stranger
test) — not ported from the TypeScript client. One dependency:
[coder/websocket](https://github.com/coder/websocket) (the Go standard
library has no WebSocket client; JSON is `encoding/json`).

## Install

```bash
go get github.com/GeltraxGT/restless-go
```

## Quickstart

Against the reference demo server (`cd restless && npm run demo`):

```go
package main

import (
	"context"
	"fmt"
	"log"

	restless "github.com/GeltraxGT/restless-go"
)

func main() {
	ctx := context.Background()
	client := restless.NewClient("ws://127.0.0.1:4731/restless",
		restless.WithToken("demo"))
	defer client.Close()

	// Register before Connect: subscriptions piggyback in hello,
	// first render costs one round trip.
	sub, err := client.Live("tasks", nil, func(board any) {
		fmt.Println("board:", board)
	})
	if err != nil {
		log.Fatal(err)
	}
	_ = sub
	if err := client.Connect(ctx); err != nil {
		log.Fatal(err)
	}

	ack, err := client.Call(ctx, "create", map[string]any{"title": "Ship it"})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("ack:", ack)
}
```

Run the bundled demo (task board + offline queue + resume):

```bash
go run github.com/GeltraxGT/restless-go/cmd/restless-demo@latest
# or from a clone: go run ./cmd/restless-demo
```

## API

| Operation | Go |
|---|---|
| Connect/auth | `NewClient(url, WithToken(t))`, `client.Connect(ctx)` |
| Subscribe | `sub, _ := client.Live("tasks", args, cb)` — callback and/or `sub.Updates()` channel, `sub.Value()` |
| Action | `ack, err := client.Call(ctx, "create", args)` — offline outbox + idempotency built in |
| Disconnect/resume | `client.Disconnect()` keeps session/outbox; `client.Connect(ctx)` resumes, `client.Resumed()` |
| Liveness | `rtt, err := client.Ping(ctx)` |
| Errors | `*restless.Error` with `Code`/`Message` (unauthorized, forbidden, not_found, conflict, …) |
| Patch | `restless.ApplyPatch(doc, patch)` — pure, exported for tests/tools |

Semantics that matter:

- **Offline outbox:** `Call` queues first, flushes on reconnect with the
  same frame id and idempotency key — handler runs effectively once.
  `ctx` cancels the wait, not the queued action.
- **Resume:** session id + resume token + highest applied `seq` ride
  the next hello; missed frames replay. Fresh session ⇒ re-subscribe
  and fresh snapshots, handled internally.
- **Auto-reconnect** with backoff (250 ms → 5 s) by default;
  `WithReconnect(false)` to drive it yourself. Pre-welcome
  `unauthorized`/`version` is fatal.
- **Callbacks** run on the read goroutine; replica values are deep
  copies. `Updates()` drops intermediate states for slow consumers
  (state, not an event log).
- Capabilities: offers `piggyback` only, so no `batch`/`compressed`
  frames are negotiated (both are still decoded if a server sends
  them). JSON numbers decode as `float64`; keep large ids as strings.

## Proof

```bash
go vet ./... && go test ./...     # patch + client vs spec-faithful fake server
./scripts/e2e.sh                  # vs reference Node demo server:
                                  # subscribe, live diffs from another
                                  # client, action roundtrip, disconnect
                                  # resume, offline flush exactly-once
```

CI runs unit tests (Go 1.24/1.25) and the E2E job against a fresh
clone of the reference server. The conformance vectors in the
restless repo are server-wire scripts; the client-applicable parts
(patch shapes, frame handling) are covered by unit + E2E tests here —
server-only vectors (auth close codes, piggyback caps, …) are not
re-run from Go.

## Limits

- No optimistic-update overlay, HTTP bootstrap, or edge boot yet
  (additive protocol extensions; plain subscribe/snapshot path used).
- Outbox is in-memory (no disk persistence across process restarts).
- Not audited; use `wss://` outside localhost, tokens are bearer secrets.

MIT. Protocol: [GeltraxGT/restless](https://github.com/GeltraxGT/restless) `SPEC.md`.
