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

// flakySource returns 1 on its first call. After that it returns errBackend
// while fail is set, otherwise the call number.
func flakySource(calls *int32, fail *atomic.Bool) memoize.KeySourceFunc[string, int] {
	return func(ctx context.Context, key string) (int, error) {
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

func failingAfterFirst() (*int32, *atomic.Bool, memoize.KeySourceFunc[string, int]) {
	var calls int32
	fail := &atomic.Bool{}
	fail.Store(true)
	return &calls, fail, flakySource(&calls, fail)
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
		t.Fatalf("expected backend error without WithExtendOnError, got %v", err)
	}
}

func TestExtendOnErrorKeepsValueAndBacksOff(t *testing.T) {
	calls, fail, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(time.Hour),
		memoize.WithMaximumResponseTime(time.Second),
		memoize.WithExtendOnError(30*time.Millisecond),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(10 * time.Millisecond)

	// The refresh fails: the caller waiting on it gets the cached value.
	mustGet(t, m, 1)
	if got := atomic.LoadInt32(calls); got != 2 {
		t.Fatalf("expected one failed refresh, got %d calls", got)
	}

	// The value is fresh for the extension, so the source is left alone.
	for i := 0; i < 5; i++ {
		mustGet(t, m, 1)
	}
	if got := atomic.LoadInt32(calls); got != 2 {
		t.Fatalf("expected no source calls during the extension, got %d", got)
	}

	// After the extension the next Get retries. It fails again: extended again.
	time.Sleep(35 * time.Millisecond)
	mustGet(t, m, 1)
	if got := atomic.LoadInt32(calls); got != 3 {
		t.Fatalf("expected a retry after the extension, got %d calls", got)
	}

	// The backend recovers: the next retry returns the fresh value.
	fail.Store(false)
	time.Sleep(35 * time.Millisecond)
	mustGet(t, m, 4)
}

func TestExtendOnErrorWithGetFresh(t *testing.T) {
	_, _, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(time.Hour),
		memoize.WithExtendOnError(time.Hour),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(10 * time.Millisecond)

	v, err := m.GetFresh("k")
	if err != nil || v != 1 {
		t.Fatalf("expected 1 from GetFresh, got %d, %v", v, err)
	}
}

func TestExtendOnErrorAfterSlowRefreshFails(t *testing.T) {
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
		memoize.WithExtendOnError(time.Hour),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(10 * time.Millisecond)

	// Slow refresh: stale value after maxResponseTime, as without the option.
	mustGet(t, m, 1)

	// Once the background refresh fails, the value is extended.
	close(release)
	<-finished
	time.Sleep(5 * time.Millisecond) // let fetch store the result
	mustGet(t, m, 1)
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("expected one refresh, got %d calls", got)
	}
}

func TestExtendOnErrorOnTimeout(t *testing.T) {
	var calls int32
	m := memoize.NewKeyed[string, int](
		func(ctx context.Context, key string) (int, error) {
			if atomic.AddInt32(&calls, 1) == 1 {
				return 1, nil
			}
			<-ctx.Done()
			return 0, ctx.Err()
		},
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(time.Hour),
		memoize.WithHardTimeout(10*time.Millisecond),
		memoize.WithExtendOnError(time.Hour),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(10 * time.Millisecond)
	mustGet(t, m, 1) // stale while the refresh hangs

	time.Sleep(20 * time.Millisecond) // the refresh times out
	for i := 0; i < 5; i++ {
		mustGet(t, m, 1)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("expected a timeout to extend the value, got %d calls", got)
	}
}

func TestExtendOnErrorPushesMaximumTTL(t *testing.T) {
	calls, _, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(20*time.Millisecond),
		memoize.WithMaximumResponseTime(time.Second),
		memoize.WithExtendOnError(50*time.Millisecond),
		memoize.WithCleanupInterval(0),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(10 * time.Millisecond)
	mustGet(t, m, 1) // refresh fails, extended to 50ms from now

	// Past the original maximum TTL, inside the extension.
	time.Sleep(20 * time.Millisecond)
	if removed := m.Cleanup(); removed != 0 {
		t.Fatalf("expected cleanup to keep the extended value, removed %d", removed)
	}
	mustGet(t, m, 1)
	if got := atomic.LoadInt32(calls); got != 2 {
		t.Fatalf("expected no retry during the extension, got %d calls", got)
	}
}

func TestExtendOnErrorNotPastMaximumTTL(t *testing.T) {
	_, _, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(10*time.Millisecond),
		memoize.WithMaximumResponseTime(time.Second),
		memoize.WithExtendOnError(time.Hour),
	)
	defer m.Close()

	mustGet(t, m, 1)

	// The value expired before the refresh, so there is nothing to extend.
	time.Sleep(15 * time.Millisecond)
	if _, err := m.Get("k"); !errors.Is(err, errBackend) {
		t.Fatalf("expected backend error past max TTL, got %v", err)
	}
}

func TestExtendOnErrorColdMissReturnsError(t *testing.T) {
	m := memoize.NewKeyed[string, int](
		func(ctx context.Context, key string) (int, error) {
			return 0, errBackend
		},
		memoize.WithExtendOnError(time.Hour),
	)
	defer m.Close()

	if _, err := m.Get("k"); !errors.Is(err, errBackend) {
		t.Fatalf("expected backend error on cold miss, got %v", err)
	}
}

func TestExtendOnErrorAfterDeleteReturnsError(t *testing.T) {
	_, _, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(time.Hour),
		memoize.WithMaximumResponseTime(time.Second),
		memoize.WithExtendOnError(time.Hour),
	)
	defer m.Close()

	mustGet(t, m, 1)
	m.Delete("k")
	if _, err := m.Get("k"); !errors.Is(err, errBackend) {
		t.Fatalf("expected backend error after Delete, got %v", err)
	}
}

func TestExtendOnErrorKeepsExtendingPastMaximumTTL(t *testing.T) {
	calls, fail, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(20*time.Millisecond),
		memoize.WithMaximumResponseTime(time.Second),
		memoize.WithExtendOnError(15*time.Millisecond),
	)
	defer m.Close()

	mustGet(t, m, 1)

	// A Get every 8ms for ~10x the max TTL, with every refresh failing.
	for i := 0; i < 25; i++ {
		time.Sleep(8 * time.Millisecond)
		mustGet(t, m, 1)
	}
	retries := atomic.LoadInt32(calls) - 1
	if retries < 2 || retries > 15 {
		t.Fatalf("expected the source to be retried once per backoff, got %d retries", retries)
	}

	// The backend recovers: the next retry replaces the value.
	fail.Store(false)
	deadline := time.Now().Add(time.Second)
	for {
		v, err := m.Get("k")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if v != 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("expected a fresh value after the backend recovered")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestExtendOnErrorQuietKeyExpires(t *testing.T) {
	_, _, source := failingAfterFirst()
	m := memoize.NewKeyed[string, int](source,
		memoize.WithMinimumTTL(5*time.Millisecond),
		memoize.WithMaximumTTL(20*time.Millisecond),
		memoize.WithMaximumResponseTime(time.Second),
		memoize.WithExtendOnError(10*time.Millisecond),
	)
	defer m.Close()

	mustGet(t, m, 1)
	time.Sleep(15 * time.Millisecond)
	mustGet(t, m, 1) // refresh fails: next refresh at +10ms, expiry at +20ms

	// No requests until after the extended expiry: nothing left to extend.
	time.Sleep(30 * time.Millisecond)
	if _, err := m.Get("k"); !errors.Is(err, errBackend) {
		t.Fatalf("expected backend error for a quiet key, got %v", err)
	}
}
