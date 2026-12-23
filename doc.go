// Copyright 2026 gomaja. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package ctxsync provides a Mutex and RWMutex with cancellable lock operations.
// Their zero values are ready for use. Neither type may be copied after first
// use. Locks are not associated with a particular goroutine.
//
// LockContext and RLockContext return nil only when the caller holds the
// requested lock. An error is ctx.Err(), and the caller holds no lock. An
// already-done context fails without acquiring. A nil context panics; a context
// whose Done channel is nil behaves like the corresponding plain lock method.
// Cancellation racing acquisition can result in either successful ownership or
// cancellation. If a cancelled waiter has received a handoff, cleanup passes or
// releases that ownership before returning an error. If a custom context
// signals Done while Err still returns nil, a waiter that observes the signal
// returns context.Canceled. Context methods run outside accounting guards
// and only while the caller has no ownership or queue entry.
//
// Mutex has one fairness policy for plain and context callers. Normal mode
// permits barging. A waiter that loses after a wake rejoins at the queue head.
// An old waiter that is still denied ownership enters starvation mode after its
// wait exceeds one millisecond. Starvation mode hands ownership to the queue
// head, and ends when the recipient is the last waiter or its own wait has not
// exceeded the threshold. The threshold selects a policy; it is not a deadline
// for acquiring or returning from a method.
//
// RWMutex permits concurrent readers or one exclusive writer. An announced
// writer blocks new readers while existing readers finish. Cancelling that
// writer releases the readers it held back. Writers share Mutex's queue policy;
// queued readers are reserved as a batch before a succeeding writer can proceed.
// Do not acquire recursive read locks, upgrade a read lock into a write lock, or
// downgrade a write lock into a read lock. Read lock holders must not modify
// shared data.
//
// Synchronization follows the successful lock boundaries of sync.Mutex and
// sync.RWMutex. A Mutex Unlock synchronizes before a later successful Lock,
// LockContext or TryLock. RWMutex writer Unlock synchronizes before subsequent
// successful read or writer acquisitions. A reader's RUnlock synchronizes
// before the next successful writer acquisition. Context methods and
// successful try methods have the corresponding plain method's guarantees.
// Failed try methods and context methods returning an error provide no such
// synchronization guarantee. See https://go.dev/ref/mem#locks.
//
// Unlock on an unlocked Mutex, or RWMutex.Unlock without a write lock, panics.
// RUnlock without an active read lock also panics. These misuse panics are
// recoverable, unlike the standard library locks' fatal errors. If a misuse
// panic is recovered, the lock's state is undefined; discard the lock. A lock
// need not be released by the goroutine that acquired it.
//
// Uncontended paths allocate nothing and do not call Done. A contended
// Mutex may allocate a queue, including losing candidates during publication.
// Waiter nodes are pooled. Each prepared waiter allocates one fresh buffered
// channel, even if the wait ends before registration. A writer that queues
// and then drains readers needs two. Pool misses and context methods such
// as lazy Done initialization can allocate separately. No method starts a
// goroutine.
//
// A lock may be reused across testing/synctest bubbles in sequence. Goroutines
// in different bubbles, or inside and outside a bubble, must not contend for
// the same lock simultaneously.
//
// Accounting requires fewer than 1<<28 counted waiters per Mutex (including
// the RWMutex writer queue), fewer than 1<<32 outstanding claims per guard,
// and an active plus reserved reader count that fits in an int.
package ctxsync
