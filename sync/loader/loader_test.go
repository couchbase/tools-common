package loader

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	ttl     = time.Minute
	timeout = 10 * time.Second
)

// newValues returns a cache of the given size over fn.
func newValues[V any](t *testing.T, size int, fn Func[string, V]) *Values[string, V] {
	l, err := NewValues(size, ttl, timeout, fn)
	require.NoError(t, err)

	return l
}

// counter returns a load function which returns the number of loads so far, after blocking on release when it's
// non-nil, and the number of loads.
func counter(release <-chan struct{}) (Func[string, int], *atomic.Int64) {
	var loads atomic.Int64

	fn := func(ctx context.Context, _ string) (int, error) {
		n := int(loads.Add(1))

		if release == nil {
			return n, nil
		}

		select {
		case <-release:
			return n, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}

	return fn, &loads
}

func TestNewRejectsInvalidSize(t *testing.T) {
	fn, _ := counter(nil)

	_, err := NewValues(0, ttl, timeout, fn)
	require.Error(t, err)
}

func TestValuesCachesUntilExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fn, loads := counter(nil)
		l := newValues(t, 10, fn)

		for range 2 {
			value, err := l.Get(context.Background(), "key")
			require.NoError(t, err)
			require.Equal(t, 1, value)
		}

		time.Sleep(ttl)

		value, err := l.Get(context.Background(), "key")
		require.NoError(t, err)
		require.Equal(t, 2, value)
		require.EqualValues(t, 2, loads.Load())
	})
}

func TestValuesLoadsAgainWhenRejected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fn, _ := counter(nil)
		l := newValues(t, 10, fn)

		_, err := l.Get(context.Background(), "key")
		require.NoError(t, err)

		value, err := l.Get(context.Background(), "key", WithAccept(func(v int) bool { return v >= 2 }))
		require.NoError(t, err)
		require.Equal(t, 2, value)
	})
}

func TestValuesTakesAnyValueWithNilAccept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fn, loads := counter(nil)
		l := newValues(t, 10, fn)

		for range 2 {
			value, err := l.Get(context.Background(), "key", WithAccept[int](nil))
			require.NoError(t, err)
			require.Equal(t, 1, value)
		}

		require.EqualValues(t, 1, loads.Load())
	})
}

func TestValuesSharesLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		fn, loads := counter(release)
		l := newValues(t, 10, fn)

		values := make(chan int, 3)

		for range 3 {
			go func() {
				value, err := l.Get(context.Background(), "key")
				assert.NoError(t, err)
				values <- value
			}()
		}

		synctest.Wait()
		close(release)

		for range 3 {
			require.Equal(t, 1, <-values)
		}

		require.EqualValues(t, 1, loads.Load())
	})
}

func TestValuesDoesNotCacheFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var (
			loads atomic.Int64
			fail  = errors.New("fail")
		)

		l := newValues(t, 10, func(context.Context, string) (int, error) {
			if loads.Add(1) == 1 {
				return 0, fail
			}

			return 1, nil
		})

		_, err := l.Get(context.Background(), "key")
		require.ErrorIs(t, err, fail)

		value, err := l.Get(context.Background(), "key")
		require.NoError(t, err)
		require.Equal(t, 1, value)
	})
}

func TestValuesCarriesOnLoadOnceStarterHasGone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		fn, loads := counter(release)
		l := newValues(t, 10, fn)

		ctx, cancel := context.WithCancel(context.Background())

		starter := make(chan error, 1)

		go func() {
			_, err := l.Get(ctx, "key")
			starter <- err
		}()

		synctest.Wait()

		joiner := make(chan int, 1)

		go func() {
			value, err := l.Get(context.Background(), "key")
			assert.NoError(t, err)
			joiner <- value
		}()

		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-starter, context.Canceled)

		close(release)
		require.Equal(t, 1, <-joiner)

		// The load was cached, despite its starter having gone
		value, err := l.Get(context.Background(), "key")
		require.NoError(t, err)
		require.Equal(t, 1, value)
		require.EqualValues(t, 1, loads.Load())
	})
}

func TestValuesBoundsLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fn, _ := counter(make(chan struct{}))
		l := newValues(t, 10, fn)

		start := time.Now()

		_, err := l.Get(context.Background(), "key")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, timeout, time.Since(start))
	})
}

func TestValuesLoadsAgainForJoinerWhichRejects(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		fn, loads := counter(release)
		l := newValues(t, 10, fn)

		// Neither the starter nor the joiner takes the first load, but only the joiner loads again, as the starter's
		// load started after it did
		reject := WithAccept(func(v int) bool { return v >= 2 })

		values := make(chan int, 2)

		get := func() {
			value, err := l.Get(context.Background(), "key", reject)
			assert.NoError(t, err)
			values <- value
		}

		go get()
		synctest.Wait()

		go get()
		synctest.Wait()

		close(release)

		got := []int{<-values, <-values}
		slices.Sort(got)

		require.Equal(t, []int{1, 2}, got)
		require.EqualValues(t, 2, loads.Load())
	})
}

func TestValuesEvictsLeastRecentlyUsed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var loads atomic.Int64

		l := newValues(t, 2, func(_ context.Context, key string) (string, error) {
			loads.Add(1)
			return key, nil
		})

		get := func(key string) {
			value, err := l.Get(context.Background(), key)
			require.NoError(t, err)
			require.Equal(t, key, value)
		}

		get("a")
		get("b")
		get("a")

		// Full, so "b" is evicted as the least recently used
		get("c")
		require.ElementsMatch(t, []string{"a", "c"}, l.cache.Keys())
		require.EqualValues(t, 3, loads.Load())
	})
}

func TestValuesDeleteLoadsAgain(t *testing.T) {
	fn, loads := counter(nil)
	l := newValues(t, 10, fn)

	value, err := l.Get(context.Background(), "key")
	require.NoError(t, err)
	require.Equal(t, 1, value)

	l.Delete("key")

	value, err = l.Get(context.Background(), "key")
	require.NoError(t, err)
	require.Equal(t, 2, value)
	require.EqualValues(t, 2, loads.Load())
}

func TestValuesDeleteDropsLoadInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var loads atomic.Int64

		// The first load is slow, so it finishes after the one started by the call after the delete
		fn := func(_ context.Context, _ string) (int, error) {
			n := int(loads.Add(1))
			if n == 1 {
				time.Sleep(timeout / 2)
			}

			return n, nil
		}

		l := newValues(t, 10, fn)

		var stale int

		done := make(chan struct{})

		go func() {
			defer close(done)

			stale, _ = l.Get(context.Background(), "key")
		}()

		synctest.Wait()
		l.Delete("key")

		value, err := l.Get(context.Background(), "key")
		require.NoError(t, err)
		require.Equal(t, 2, value)

		// The load in flight at the delete still returns its value, but doesn't overwrite the newer one
		<-done
		require.Equal(t, 1, stale)

		value, err = l.Get(context.Background(), "key")
		require.NoError(t, err)
		require.Equal(t, 2, value)
		require.EqualValues(t, 2, loads.Load())
	})
}
