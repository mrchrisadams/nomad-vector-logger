package main

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/nomad/api"
	"github.com/zerodha/logf"
)

// TestRaceConditionExpiredAllocs demonstrates the race condition
// where expiredAllocs is accessed without proper synchronization.
// Run with: go test -race -run TestRaceConditionExpiredAllocs
func TestRaceConditionExpiredAllocs(t *testing.T) {
	// Create a minimal app with the problematic shared state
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

	// Simulate the race condition by having multiple goroutines
	// access expiredAllocs concurrently - one appending, one reading/clearing

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup

	// Goroutine 1: Simulates UpdateAllocs appending to expiredAllocs WITHOUT lock
	// This mimics the bug on line 121 of app.go
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			select {
			case <-ctx.Done():
				return
			default:
				// BUG: This append happens without holding a lock in the real code
				app.expiredAllocs = append(app.expiredAllocs, "alloc-"+string(rune('a'+i%26)))
				time.Sleep(time.Millisecond)
			}
		}
	}()

	// Goroutine 2: Simulates CleanupAllocs reading and clearing expiredAllocs WITH lock
	// This mimics the cleanup worker behavior
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
				app.Lock()
				// Reading expiredAllocs while goroutine 1 might be appending
				for _, id := range app.expiredAllocs {
					_ = id // simulate processing
				}
				app.expiredAllocs = nil
				app.Unlock()
				time.Sleep(5 * time.Millisecond)
			}
		}
	}()

	// Goroutine 3: Another reader to increase race likelihood
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
				// Reading without lock - mimics potential other access patterns
				_ = len(app.expiredAllocs)
				time.Sleep(2 * time.Millisecond)
			}
		}
	}()

	wg.Wait()
}

// TestRaceConditionInUpdateAllocsExpiredAllocs demonstrates the specific race condition
// in UpdateAllocs where expiredAllocs is appended to without holding the lock.
// The bug is on line 121 of app.go:
//   app.expiredAllocs = append(app.expiredAllocs, r.ID)
// This should be wrapped in app.Lock()/app.Unlock()
// Run with: go test -race -run TestRaceConditionInUpdateAllocsExpiredAllocs
func TestRaceConditionInUpdateAllocsExpiredAllocs(t *testing.T) {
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

	// Simulate the UpdateAllocs behavior: appending to expiredAllocs WITHOUT lock
	// This is exactly what happens in UpdateAllocs line 121
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
				// BUG REPRODUCTION: This mimics line 121 in app.go
				// app.expiredAllocs = append(app.expiredAllocs, r.ID)
				// Note: NO LOCK is held here - this is the bug!
				app.expiredAllocs = append(app.expiredAllocs, "expired-alloc")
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

	// If we get here without the race detector complaining, the test passes
	// But with -race flag, this should fail due to the data race
}

// TestRaceConditionAllocsMap demonstrates another potential race condition
// where the allocs map could be accessed unsafely.
// Run with: go test -race -run TestRaceConditionAllocsMap
func TestRaceConditionAllocsMap(t *testing.T) {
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
