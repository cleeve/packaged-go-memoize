package memoize_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/packaged-go/memoize"
)

var errBackend = errors.New("backend down")

// failingAfterFirst returns a source that succeeds with 1 on its first call.
// After that it returns errBackend while fail is set, otherwise the call
// number.
func failingAfterFirst() (*int32, *atomic.Bool, memoize.KeySourceFunc[string, int]) {
	calls := new(int32)
	fail := new(atomic.Bool)
	fail.Store(true)
	return calls, fail, func(ctx context.Context, key string) (int, error) {
		n := atomic.AddInt32(calls, 1)
		if n > 1 && fail.Load() {
			return 0, errBackend
		}
		return int(n), nil
	}
}

func mustGet(t *testing.T, m *memoize.Memoizer[string, int, memoize.Params], want int) {
	t.Helper()
	v, err := m.Get("k")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if v != want {
		t.Fatalf("expected %d, got %d", want, v)
	}
}

func TestDefaultRefreshErrorReplacesValue(t *testing.T) {
	_, _, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(time.Hour),
		memoize.WithMaximumResponseTime(time.Second),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(10 * time.Millisecond)

	if _, err := m.Get("k"); !errors.Is(err, errBackend) {
		t.Fatalf("expected backend error without WithStaleOnError, got %v", err)
	}
}

func TestStaleOnErrorServesStaleAndBacksOff(t *testing.T) {
	calls, fail, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(time.Hour),
		memoize.WithMaximumResponseTime(time.Second),
		memoize.WithMaximumErrorTTL(30*time.Millisecond),
		memoize.WithStaleOnError(true),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(10 * time.Millisecond)

	// The refresh fails: the caller waiting on it gets the stale value.
	mustGet(t, m, 1)
	if got := atomic.LoadInt32(calls); got != 2 {
		t.Fatalf("expected one failed refresh, got %d calls", got)
	}

	// The error is cached, so the source is left alone until it expires.
	for i := 0; i < 5; i++ {
		mustGet(t, m, 1)
	}
	if got := atomic.LoadInt32(calls); got != 2 {
		t.Fatalf("expected the cached error to back off the source, got %d calls", got)
	}

	// After the error TTL the next Get retries. It fails again: still stale.
	time.Sleep(35 * time.Millisecond)
	mustGet(t, m, 1)
	if got := atomic.LoadInt32(calls); got != 3 {
		t.Fatalf("expected a retry after the error TTL, got %d calls", got)
	}

	// The backend recovers: the next retry returns the fresh value.
	fail.Store(false)
	time.Sleep(35 * time.Millisecond)
	mustGet(t, m, 4)
}

func TestStaleOnErrorStopsAtMaximumTTL(t *testing.T) {
	calls, _, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(60*time.Millisecond),
		memoize.WithMaximumResponseTime(time.Second),
		memoize.WithMaximumErrorTTL(15*time.Millisecond),
		memoize.WithStaleOnError(true),
	)
	defer m.Close()

	start := time.Now()
	mustGet(t, m, 1)

	// Every refresh fails: the stale value is served until maxTTL, then errors.
	for {
		time.Sleep(4 * time.Millisecond)
		v, err := m.Get("k")
		elapsed := time.Since(start)
		if err != nil {
			if !errors.Is(err, errBackend) {
				t.Fatalf("expected backend error, got %v", err)
			}
			if elapsed < 60*time.Millisecond {
				t.Fatalf("error returned at %v, before maxTTL", elapsed)
			}
			break
		}
		if v != 1 {
			t.Fatalf("expected 1, got %d", v)
		}
		if elapsed > 110*time.Millisecond {
			t.Fatalf("still served at %v, well past maxTTL", elapsed)
		}
	}

	// Backed off: far fewer source calls than Gets (~15 Gets before maxTTL).
	if got := atomic.LoadInt32(calls); got > 7 {
		t.Fatalf("expected about one retry per error TTL, got %d calls", got)
	}
}

func TestStaleOnErrorWithGetFresh(t *testing.T) {
	_, _, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(time.Hour),
		memoize.WithStaleOnError(true),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(10 * time.Millisecond)

	v, err := m.GetFresh("k")
	if err != nil || v != 1 {
		t.Fatalf("expected stale 1 from GetFresh, got %d, %v", v, err)
	}
}

func TestStaleOnErrorAfterSlowRefreshFails(t *testing.T) {
	var calls int32
	release := make(chan struct{})
	finished := make(chan struct{})
	m := memoize.NewKeyed[string, int](
		func(ctx context.Context, key string) (int, error) {
			if atomic.AddInt32(&calls, 1) == 1 {
				return 1, nil
			}
			defer close(finished)
			<-release
			return 0, errBackend
		},
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(time.Hour),
		memoize.WithMaximumResponseTime(5*time.Millisecond),
		memoize.WithMaximumErrorTTL(time.Hour),
		memoize.WithStaleOnError(true),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(10 * time.Millisecond)

	// Slow refresh: stale value after maxResponseTime, as without the option.
	mustGet(t, m, 1)

	// Once the background refresh fails, the cached error serves the stale value.
	close(release)
	<-finished
	time.Sleep(5 * time.Millisecond) // let fetch store the result
	mustGet(t, m, 1)
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("expected one refresh, got %d calls", got)
	}
}

func TestStaleOnErrorCleanupKeepsStaleValue(t *testing.T) {
	_, _, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(time.Hour),
		memoize.WithMaximumResponseTime(time.Second),
		memoize.WithMaximumErrorTTL(10*time.Millisecond),
		memoize.WithCleanupInterval(0),
		memoize.WithStaleOnError(true),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(10 * time.Millisecond)
	mustGet(t, m, 1)

	// The cached error has expired, but the stale value it kept has not.
	time.Sleep(15 * time.Millisecond)
	if removed := m.Cleanup(); removed != 0 {
		t.Fatalf("expected cleanup to keep the stale value, removed %d", removed)
	}
	mustGet(t, m, 1)
}

func TestStaleOnErrorColdMissReturnsError(t *testing.T) {
	m := memoize.NewKeyed[string, int](
		func(ctx context.Context, key string) (int, error) {
			return 0, errBackend
		},
		memoize.WithStaleOnError(true),
	)
	defer m.Close()

	if _, err := m.Get("k"); !errors.Is(err, errBackend) {
		t.Fatalf("expected backend error on cold miss, got %v", err)
	}
}

func TestStaleOnErrorAfterDeleteReturnsError(t *testing.T) {
	_, _, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(time.Hour),
		memoize.WithMaximumResponseTime(time.Second),
		memoize.WithStaleOnError(true),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(10 * time.Millisecond)
	mustGet(t, m, 1)

	m.Delete("k")
	if _, err := m.Get("k"); !errors.Is(err, errBackend) {
		t.Fatalf("expected backend error after Delete, got %v", err)
	}
}
