// Copyright 2026 gomaja. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ctxsync

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestContextDoneInitializationAllocations(t *testing.T) {
	skipRacePoolAllocations(t)
	for _, kind := range []string{"mutex", "rw-reader", "rw-writer"} {
		for _, cancelWait := range []bool{false, true} {
			for _, warmDone := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/cancel=%v/warmDone=%v", kind, cancelWait, warmDone), func(t *testing.T) {
					var m Mutex
					var rw RWMutex
					contexts := make([]context.Context, 100+allocationWarmup)
					cancels := make([]context.CancelFunc, len(contexts))
					for i := range contexts {
						contexts[i], cancels[i] = context.WithCancel(context.Background())
						if warmDone {
							_ = contexts[i].Done()
						}
					}
					defer func() {
						for _, c := range cancels {
							c()
						}
					}()
					jobs, results := make(chan int), make(chan error)
					stopped := make(chan struct{})
					go func() {
						defer close(stopped)
						for i := range jobs {
							var err error
							switch kind {
							case "mutex":
								err = m.LockContext(contexts[i])
								if err == nil {
									m.Unlock()
								}
							case "rw-reader":
								err = rw.RLockContext(contexts[i])
								if err == nil {
									rw.RUnlock()
								}
							case "rw-writer":
								err = rw.LockContext(contexts[i])
								if err == nil {
									rw.Unlock()
								}
							}
							results <- err
						}
					}()
					defer func() { close(jobs); <-stopped }()
					iteration := 0
					allocs := allocationTotal(t, 100, func() {
						switch kind {
						case "mutex":
							m.Lock()
						case "rw-reader":
							rw.Lock()
						case "rw-writer":
							rw.RLock()
						}
						jobs <- iteration
						if kind == "mutex" {
							waitMutexWaiters(t, &m, 1)
						} else {
							waitRWPending(t, &rw, map[bool]int{true: 1, false: 0}[kind == "rw-reader"])
						}
						unlock := func() {
							switch kind {
							case "mutex":
								m.Unlock()
							case "rw-reader":
								rw.Unlock()
							case "rw-writer":
								rw.RUnlock()
							}
						}
						if cancelWait {
							cancels[iteration]()
							if err := <-results; !errors.Is(err, context.Canceled) {
								panic(err)
							}
							unlock()
						} else {
							unlock()
							if err := <-results; err != nil {
								panic(err)
							}
						}
						iteration++
					})
					t.Logf("total allocations across 100 contended calls = %d", allocs)
					want := uint64(200)
					if warmDone {
						want = 100
					}
					if allocs != want {
						t.Fatalf("got %d total allocations, want %d", allocs, want)
					}
				})
			}
		}
	}
}

func TestUnusedContextFastPaths(t *testing.T) {
	var m Mutex
	var rw RWMutex
	for _, p := range lockPaths(&m, &rw) {
		if p.name == "drain" { // Same uncontended writer method.
			continue
		}
		t.Run(p.name, func(t *testing.T) {
			doneCalls := 0
			contexts := make([]observedContext, 100+allocationWarmup)
			for i := range contexts {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				contexts[i] = observedContext{ctx, func(method string) {
					if method == "Done" {
						doneCalls++
					}
				}}
			}
			i := 0
			allocs := allocationTotal(t, 100, func() {
				if err := p.acquire(&contexts[i]); err != nil {
					panic(err)
				}
				p.unlock()
				i++
			})
			if allocs != 0 || doneCalls != 0 {
				t.Fatalf("unused contexts: %d allocations, %d Done calls", allocs, doneCalls)
			}
		})
	}
}

func TestWriterQueueAndDrainAllocations(t *testing.T) {
	skipRacePoolAllocations(t)
	var rw RWMutex
	jobs, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for range jobs {
			if err := rw.LockContext(context.Background()); err != nil {
				panic(err)
			}
			rw.Unlock()
			done <- struct{}{}
		}
	}()
	var readHeld, writeHeld bool
	defer func() {
		if writeHeld {
			rw.w.Unlock()
		}
		if readHeld {
			rw.RUnlock()
		}
		close(jobs)
		for range done {
		}
	}()
	allocs := allocationTotal(t, 100, func() {
		rw.RLock()
		readHeld = true
		// Hold writer serialization until the caller queues, then keep
		// the read lock until it has installed its drain waiter.
		rw.w.Lock()
		writeHeld = true
		jobs <- struct{}{}
		waitMutexWaiters(t, &rw.w, 1)
		rw.w.Unlock()
		writeHeld = false
		waitRWPending(t, &rw, 0)
		rw.RUnlock()
		readHeld = false
		<-done
	})
	if allocs != 200 {
		t.Fatalf("writer queue and drain: %d allocations, want 200", allocs)
	}
}
