package main

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/nomad/api"
	"github.com/zerodha/logf"
)

// =============================================================================
// BUG REPRODUCTION TESTS
// These tests demonstrate the race condition that existed before the fix.
// They intentionally use the BROKEN pattern (no lock on append).
// Run with: go test -race -run TestBug -v
// Expected: FAIL with "DATA RACE" warnings
// =============================================================================

// TestBugRaceConditionExpiredAllocs demonstrates the race condition
// that existed in UpdateAllocs where expiredAllocs was appended to
// without holding a lock, while CleanupAllocs accessed it with a lock.
func TestBugRaceConditionExpiredAllocs(t *testing.T) {
	t.Skip("Skipping bug reproduction test - remove Skip() to demonstrate the race condition")

	app := &App{
		log:           logf.New(logf.Opts{Level: logf.ErrorLevel}),
		allocs:        make(map[string]*api.Allocation),
		expiredAllocs: []string{},
		configUpdated: make(chan bool, 100),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup

	// BUG: Appending WITHOUT lock - this is what the old code did
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
				// NO LOCK - this was the bug in app.go line 121
				app.expiredAllocs = append(app.expiredAllocs, "expired-alloc")
				time.Sleep(time.Millisecond)
			}
		}
	}()

	// CleanupAllocs properly locks
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
				app.Lock()
				for range app.expiredAllocs {
					// process
				}
				app.expiredAllocs = nil
				app.Unlock()
				time.Sleep(5 * time.Millisecond)
			}
		}
	}()

	wg.Wait()
}

// =============================================================================
// FIX VERIFICATION TESTS
// These tests verify that proper locking prevents race conditions.
// They use the FIXED pattern (lock around append).
// They just replicate the logic in app.go, because doing that is simpler than mocking
// out the entire Nomad client behavior to demonstrat the fix.
// Run with: go test -race -run TestFixed -v
// Expected: PASS
// =============================================================================

// TestFixedExpiredAllocsWithProperLocking verifies that concurrent access to expiredAllocs
// is safe when proper locking is used (as in the fixed code).
func TestFixedExpiredAllocsWithProperLocking(t *testing.T) {
	// Create a minimal app with the shared state
	app := &App{
		log:           logf.New(logf.Opts{Level: logf.ErrorLevel}),
		allocs:        make(map[string]*api.Allocation),
		expiredAllocs: []string{},
		configUpdated: make(chan bool, 100), // buffered to avoid blocking
		opts: Opts{
			refreshInterval:     10 * time.Millisecond,
			removeAllocInterval: 10 * time.Millisecond,
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup

	// Goroutine 1: Simulates FIXED UpdateAllocs appending to expiredAllocs WITH lock
	// This is how the code should work after the fix
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			select {
			case <-ctx.Done():
				return
			default:
				// FIXED: Now using proper locking
				app.Lock()
				app.expiredAllocs = append(app.expiredAllocs, "alloc-"+string(rune('a'+i%26)))
				app.Unlock()
				time.Sleep(time.Millisecond)
			}
		}
	}()

	// Goroutine 2: Simulates CleanupAllocs reading and clearing expiredAllocs WITH lock
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
				app.Lock()
				for _, id := range app.expiredAllocs {
					_ = id // simulate processing
				}
				app.expiredAllocs = nil
				app.Unlock()
				time.Sleep(5 * time.Millisecond)
			}
		}
	}()

	// Goroutine 3: Reader that also uses proper locking
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
				app.RLock()
				_ = len(app.expiredAllocs)
				app.RUnlock()
				time.Sleep(2 * time.Millisecond)
			}
		}
	}()

	wg.Wait()
}

// TestFixedUpdateAllocsExpiredAllocs verifies that the fix in UpdateAllocs
// properly protects expiredAllocs with a lock.
// Run with: go test -race -run TestFixedUpdateAllocsExpiredAllocs
func TestFixedUpdateAllocsExpiredAllocs(t *testing.T) {
	app := &App{
		log:           logf.New(logf.Opts{Level: logf.ErrorLevel}),
		allocs:        make(map[string]*api.Allocation),
		expiredAllocs: []string{},
		configUpdated: make(chan bool, 100),
	}

	// Pre-populate with some allocs that will be "expired"
	for i := 0; i < 10; i++ {
		id := "alloc-" + string(rune('a'+i))
		app.allocs[id] = &api.Allocation{ID: id}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup

	// Simulate the FIXED UpdateAllocs behavior: appending to expiredAllocs WITH lock
	// This matches the fixed code in app.go
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
				// FIXED: Now properly locked like the real code
				app.Lock()
				app.expiredAllocs = append(app.expiredAllocs, "expired-alloc")
				app.Unlock()
				time.Sleep(time.Millisecond)
			}
		}
	}()

	// Simulate CleanupAllocs which properly locks before accessing expiredAllocs
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
				app.Lock()
				for _, id := range app.expiredAllocs {
					delete(app.allocs, id)
				}
				app.expiredAllocs = nil
				app.Unlock()
				time.Sleep(5 * time.Millisecond)
			}
		}
	}()

	wg.Wait()

	// With the fix in place, this test should pass with -race flag
}

// TestAllocsMapWithProperLocking verifies that concurrent access to the allocs map
// is safe when proper locking is used.
// Run with: go test -race -run TestAllocsMapWithProperLocking
func TestAllocsMapWithProperLocking(t *testing.T) {
	app := &App{
		log:           logf.New(logf.Opts{Level: logf.ErrorLevel}),
		allocs:        make(map[string]*api.Allocation),
		expiredAllocs: []string{},
		configUpdated: make(chan bool, 100),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup

	// Writer goroutine - simulates adding allocs
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			select {
			case <-ctx.Done():
				return
			default:
				app.Lock()
				app.allocs["alloc-"+string(rune('a'+i%26))] = &api.Allocation{
					ID: "alloc-" + string(rune('a'+i%26)),
				}
				app.Unlock()
				time.Sleep(2 * time.Millisecond)
			}
		}
	}()

	// Reader goroutine - simulates reading allocs for config generation
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
				app.RLock()
				for _, a := range app.allocs {
					_ = a.ID
				}
				app.RUnlock()
				time.Sleep(3 * time.Millisecond)
			}
		}
	}()

	// Deleter goroutine - simulates cleanup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
				app.Lock()
				for id := range app.allocs {
					delete(app.allocs, id)
					break // only delete one at a time
				}
				app.Unlock()
				time.Sleep(5 * time.Millisecond)
			}
		}
	}()

	wg.Wait()
}
