// Copyright 2026 gomaja. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ctxsync

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"
)

type observedContext struct {
	context.Context
	onCall func(string)
}

func (c *observedContext) Err() error {
	c.onCall("Err")
	return c.Context.Err()
}

func (c *observedContext) Done() <-chan struct{} {
	c.onCall("Done")
	return c.Context.Done()
}

type lockPath struct {
	name          string
	hold, release func()
	acquire       func(context.Context) error
	unlock        func()
	queued        func() bool
}

// A fake timeout can run after Wait returns. Take the accounting guard
// to order the inspection before any subsequent queue cleanup.
func (p lockPath) isQueued(t *testing.T, rw *RWMutex) bool {
	t.Helper()
	if !rw.guard.TryLock() {
		t.Fatal("accounting guard retained")
	}
	defer rw.guard.Unlock()
	return p.queued()
}

// Exercise both ways a writer can block, including a second Done call
// when the writer must also queue on the internal Mutex.
func lockPaths(m *Mutex, rw *RWMutex) []lockPath {
	return []lockPath{
		{"mutex", m.Lock, m.Unlock, m.LockContext, m.Unlock, func() bool { return m.state.Load() >= mutexWaiter }},
		{"reader", rw.Lock, rw.Unlock, rw.RLockContext, rw.RUnlock, func() bool { return rw.head != nil }},
		{"drain", rw.RLock, rw.RUnlock, rw.LockContext, rw.Unlock, func() bool { return rw.drain != nil }},
		{"writer", rw.Lock, rw.Unlock, rw.LockContext, rw.Unlock, func() bool { return rw.w.state.Load() >= mutexWaiter }},
	}
}

func checkIdle(t *testing.T, m *Mutex, rw *RWMutex) {
	t.Helper()
	for _, mu := range []*Mutex{m, &rw.w} {
		if mu.state.Load() != 0 {
			t.Fatalf("retained mutex state %d", mu.state.Load())
		}
		if q := mu.queue.Load(); q != nil {
			if !q.guard.TryLock() {
				t.Fatal("queue guard retained")
			}
			q.guard.Unlock()
			if q.head != nil || q.tail != nil || q.hand != nil {
				t.Fatal("retained queue node or handoff")
			}
		}
	}
	if rw.readers != 0 || rw.pending || rw.writer || rw.head != nil || rw.tail != nil || rw.drain != nil {
		t.Fatal("retained reader, writer or waiter")
	}
	if !m.TryLock() || !rw.TryLock() {
		t.Fatal("locks not reusable")
	}
	m.Unlock()
	rw.Unlock()
	if !rw.TryRLock() {
		t.Fatal("reader not reusable")
	}
	rw.RUnlock()
}

// Probe each successive call until the first index beyond the cancellation
// path. The final Err must run after all queue and ownership cleanup.
func TestContextMethods(t *testing.T) {
	for index, path := range lockPaths(new(Mutex), new(RWMutex)) {
		for _, method := range []string{"Err", "Done"} {
			for _, injectPanic := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/panic=%t", path.name, method, injectPanic), func(t *testing.T) {
					for k := 1; ; k++ {
						var reached bool
						synctest.Test(t, func(t *testing.T) {
							reached = probeContextCall(t, index, method, k, injectPanic)
						})
						if !reached {
							if k == 1 {
								t.Fatal("context method never called")
							}
							break
						}
					}
				})
			}
		}
	}
}

func probeContextCall(t *testing.T, index int, method string, k int, injectPanic bool) bool {
	t.Helper()
	var reached bool
	var m Mutex
	var rw RWMutex
	p := lockPaths(&m, &rw)[index]
	p.hold()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// The releaser holds this binary semaphore until after
	// release. Channel waits are durable inside the bubble.
	gate := make(chan struct{}, 1)
	gate <- struct{}{}
	calls := 0
	wrapped := &observedContext{ctx, func(name string) {
		if name != method {
			return
		}
		calls++
		if calls == k {
			reached = true
			if injectPanic {
				panic("context method")
			}
			gate <- struct{}{}
			<-gate
		}
	}}
	var recovered any
	var err error
	go func() {
		defer func() { recovered = recover() }()
		err = p.acquire(wrapped)
		if err == nil {
			p.unlock()
		}
	}()
	synctest.Wait()
	if !reached {
		if !p.isQueued(t, &rw) {
			t.Fatal("caller never queued")
		}
		cancel()
		synctest.Wait()
		if !reached && !errors.Is(err, context.Canceled) {
			t.Fatalf("missing cancellation: %v", err)
		}
	}
	if p.isQueued(t, &rw) {
		t.Fatalf("call %d retained a waiter", k)
	}
	for _, mu := range []*Mutex{&m, &rw.w} {
		if q := mu.queue.Load(); q != nil {
			if !q.guard.TryLock() {
				t.Fatalf("call %d retained queue guard", k)
			}
			q.guard.Unlock()
		}
	}
	if p.name == "drain" && rw.w.state.Load() != 0 {
		t.Fatalf("call %d retained writer serialization", k)
	}
	p.release()
	<-gate
	synctest.Wait()
	if injectPanic && reached {
		if recovered != "context method" {
			t.Fatalf("call %d: recovered %v", k, recovered)
		}
	} else if recovered != nil || !errors.Is(err, ctx.Err()) {
		t.Fatalf("call %d: panic %v, error %v, want %v", k, recovered, err, ctx.Err())
	}
	checkIdle(t, &m, &rw)
	return reached
}

type earlyDoneContext struct {
	context.Context
	done chan struct{}
}

func (c earlyDoneContext) Done() <-chan struct{} { return c.done }

func TestCancellationDuringWaiterPreparation(t *testing.T) {
	var m Mutex
	var rw RWMutex
	for _, p := range lockPaths(&m, &rw) {
		t.Run(p.name, func(t *testing.T) {
			p.hold()
			ctx := earlyDoneContext{context.Background(), make(chan struct{})}
			var sawDone, checkedErr bool
			// Make acquisition possible after the first probe. Registration
			// must observe the cancellation before it attempts to acquire, and
			// the final Err call must run after releasing every guard and lock.
			wrapped := &observedContext{ctx, func(method string) {
				switch method {
				case "Done":
					sawDone = true
					close(ctx.done)
					p.release()
				case "Err":
					if sawDone {
						checkedErr = true
						checkIdle(t, &m, &rw)
					}
				}
			}}
			if err := p.acquire(wrapped); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled during preparation, got %v", err)
			}
			if !checkedErr {
				t.Fatal("final Err after cancellation was not called")
			}
			checkIdle(t, &m, &rw)
		})
	}
}

func TestMutexCancelledHandoffCallsErrUnlocked(t *testing.T) {
	var m Mutex
	m.Lock()
	ctx := earlyDoneContext{context.Background(), make(chan struct{})}
	var sawWake, checkedErr bool
	wrapped := &observedContext{ctx, func(method string) {
		if method == "Err" && sawWake {
			checkedErr = true
			if m.state.Load() != 0 {
				t.Fatalf("handoff Err saw retained mutex state %d", m.state.Load())
			}
			if q := m.queue.Load(); q != nil {
				if !q.guard.TryLock() {
					t.Fatal("handoff Err saw retained queue guard")
				}
				q.guard.Unlock()
			}
		}
	}}
	testHookMutexWake = func(mm *Mutex, w *waiter) {
		if mm == &m && w.mode == waiterHanded {
			sawWake = true
			close(ctx.done)
		}
	}
	t.Cleanup(func() { testHookMutexWake = nil })
	result := make(chan error, 1)
	go func() { result <- m.LockContext(wrapped) }()
	waitMutexWaiters(t, &m, 1)
	// Force starvation so Unlock hands ownership directly to the queued waiter.
	q := m.queue.Load()
	q.guard.Lock()
	m.state.Add(mutexStarving)
	q.guard.Unlock()
	m.Unlock()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled handoff returned %v", err)
	}
	if !checkedErr {
		t.Fatal("cancelled handoff did not call Err after releasing ownership")
	}
	checkIdle(t, &m, new(RWMutex))
}

func TestDoneBeforeErr(t *testing.T) {
	var m Mutex
	var rw RWMutex
	for _, p := range lockPaths(&m, &rw) {
		for _, signal := range []string{"queued", "single-receive"} {
			t.Run(p.name+"/"+signal, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					p.hold()
					ctx := earlyDoneContext{context.Background(), make(chan struct{})}
					result := make(chan error, 1)
					go func() { result <- p.acquire(ctx) }()
					synctest.Wait()
					if !p.isQueued(t, &rw) {
						t.Fatal("caller never queued")
					}
					if signal == "single-receive" {
						// Unlike a closed channel, a single send exposes a
						// lost cancellation even if the guard polls again.
						ctx.done <- struct{}{}
					} else {
						close(ctx.done)
					}
					if err := <-result; !errors.Is(err, context.Canceled) {
						t.Fatalf("Done with nil Err returned %v", err)
					}
					p.release()
					checkIdle(t, &m, &rw)
				})
			})
		}
	}
}

func TestWaitersAcrossBubbles(t *testing.T) {
	var m Mutex
	var rw RWMutex
	for _, p := range lockPaths(&m, &rw) {
		t.Run(p.name, func(t *testing.T) {
			outside := func() {
				p.hold()
				result := make(chan error, 1)
				go func() { result <- p.acquire(context.Background()) }()
				switch p.name {
				case "mutex":
					waitMutexWaiters(t, &m, 1)
				case "writer":
					waitMutexWaiters(t, &rw.w, 1)
				case "reader":
					waitRWPending(t, &rw, 1)
				case "drain":
					waitRWPending(t, &rw, 0)
				}
				p.release()
				if err := <-result; err != nil {
					t.Fatal(err)
				}
				p.unlock()
			}
			outside()
			for range 2 {
				synctest.Test(t, func(t *testing.T) {
					p.hold()
					start := time.Now()
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					result := make(chan error, 1)
					go func() { result <- p.acquire(ctx) }()
					synctest.Wait()
					if !p.isQueued(t, &rw) {
						t.Fatal("caller never queued")
					}
					if err := <-result; !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 5*time.Second {
						t.Fatalf("timeout after %v: %v", time.Since(start), err)
					}
					p.release()
					checkIdle(t, &m, &rw)
				})
			}
			outside()
		})
	}
}
