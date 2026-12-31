// SPDX-License-Identifier: MIT

package client

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	dnp3 "github.com/otfabric/go-dnp3"
)

// TestSyncWaitsForTheHandler: Sync after Connect returns once the Handler
// has returned from the responses of the startup sequence, also when it is
// slow; before that it waits, until its context ends.
func TestSyncWaitsForTheHandler(t *testing.T) {
	_, addr := outstation(t)
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	var mu sync.Mutex
	seen := map[string]bool{}
	c, err := Dial(testCtx(t), addr, WithAddresses(1, 10), WithHandler(HandlerFunc(func(_ ResponseInfo, ms []Measurement) {
		<-release
		mu.Lock()
		defer mu.Unlock()
		for _, m := range ms {
			seen[m.GV.String()] = true
		}
	})))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := c.Sync(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Sync with the Handler held: %v", err)
	}
	once.Do(func() { close(release) })
	if err := c.Sync(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) < 2 {
		t.Fatalf("Sync returned with the Handler given %v of the startup's integrity poll", seen)
	}
}

// TestSyncFromAHandler: from the Handler Sync would wait for itself: it
// fails with ErrBusy at once.
func TestSyncFromAHandler(t *testing.T) {
	_, addr := outstation(t)
	var c *Client
	ready := make(chan struct{})
	got := make(chan error, 8)
	c, err := Dial(testCtx(t), addr, WithAddresses(1, 10), WithHandler(HandlerFunc(func(ResponseInfo, []Measurement) {
		<-ready
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		select {
		case got <- c.Sync(ctx):
		default:
		}
	})))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	close(ready)
	select {
	case err := <-got:
		if !errors.Is(err, dnp3.ErrBusy) {
			t.Fatalf("Sync from the Handler: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the Handler was not called")
	}
}

// TestSyncAfterClose: a closed client delivers nothing more.
func TestSyncAfterClose(t *testing.T) {
	_, addr := outstation(t)
	c, err := Dial(testCtx(t), addr, WithAddresses(1, 10))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := c.Sync(testCtx(t)); !errors.Is(err, dnp3.ErrClosed) {
		t.Fatalf("Sync after Close: %v", err)
	}
}

// TestSyncMarksAreNotNotices: while the Handler is held, calls of Sync
// that end with their context add one mark between them, and a mark does
// not count towards the notices that make the dispatcher full, so it
// never costs the Handler a response (ResponseInfo.Missed).
func TestSyncMarksAreNotNotices(t *testing.T) {
	_, addr := outstation(t)
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	c, err := Dial(testCtx(t), addr, WithAddresses(1, 10), WithHandler(HandlerFunc(func(ResponseInfo, []Measurement) {
		<-release
	})))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	for range 50 {
		ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
		if err := c.Sync(ctx); !errors.Is(err, context.DeadlineExceeded) {
			cancel()
			t.Fatalf("Sync with the Handler held: %v", err)
		}
		cancel()
	}
	// The Handler holds one notice; held counts it and the notices
	// queued, not the marks.
	d := c.events
	d.mu.Lock()
	marks, notices := 0, 0
	for _, n := range d.queue {
		if n.synced != nil {
			marks++
		} else {
			notices++
		}
	}
	held := d.held
	d.mu.Unlock()
	if held != notices+1 {
		t.Errorf("held %d with %d notices queued and one in the Handler: a mark counted as a notice", held, notices)
	}
	if marks == 0 || marks > 2 {
		t.Errorf("%d marks queued after 50 calls of Sync", marks)
	}
	once.Do(func() { close(release) })
	if err := c.Sync(testCtx(t)); err != nil {
		t.Fatal(err)
	}
}

// TestAwaitMark: a mark delivered by the final drain of a closed client
// is a success, one not delivered is dnp3.ErrClosed, and one never
// delivered before ctx ends is ctx's error.
func TestAwaitMark(t *testing.T) {
	closed := make(chan struct{})
	close(closed)
	delivered := make(chan struct{})
	close(delivered)
	// Both delivered and closed are ready: whichever case select takes,
	// Sync succeeds.
	for range 64 {
		if err := awaitMark(context.Background(), delivered, closed); err != nil {
			t.Fatalf("a mark delivered before Close: %v", err)
		}
	}
	if err := awaitMark(context.Background(), make(chan struct{}), closed); !errors.Is(err, dnp3.ErrClosed) {
		t.Fatalf("a mark not delivered at Close: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := awaitMark(ctx, make(chan struct{}), make(chan struct{})); !errors.Is(err, context.Canceled) {
		t.Fatalf("ctx ended first: %v", err)
	}
}

// TestSyncKeepsStateChangesCoalesced: a mark of Sync at the end of the
// queue does not keep the state changes after it from being coalesced
// with the one before it, so a reconnect loop that fails while the state
// handler is held, with Sync called between the attempts, holds one state
// notice and one mark, not one of each per attempt.
func TestSyncKeepsStateChangesCoalesced(t *testing.T) {
	d := newDispatcher(&Client{})
	d.state(dnp3.StateConnecting, nil)
	for range 100 {
		d.mark()
		d.state(dnp3.StateDisconnected, errors.New("connect failed"))
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.queue) != 2 || !d.queue[0].isState || d.queue[1].synced == nil {
		t.Fatalf("%d notices queued after 100 attempts with Sync between them", len(d.queue))
	}
	if d.queue[0].state != dnp3.StateDisconnected {
		t.Fatalf("queued state %v, not the latest", d.queue[0].state)
	}
}
