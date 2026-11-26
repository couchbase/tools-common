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

// newLoader returns a loader of the given size over fn.
func newLoader[V any](t *testing.T, size int, fn Func[string, V]) *Loader[string, V] {
	l, err := New(size, ttl, timeout, fn)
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

	_, err := New(0, ttl, timeout, fn)
	require.Error(t, err)
}

func TestLoaderCachesUntilExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fn, loads := counter(nil)
		l := newLoader(t, 10, fn)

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

func TestLoaderLoadsAgainWhenRejected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fn, _ := counter(nil)
		l := newLoader(t, 10, fn)

		_, err := l.Get(context.Background(), "key")
		require.NoError(t, err)

		value, err := l.Get(context.Background(), "key", WithAccept(func(v int) bool { return v >= 2 }))
		require.NoError(t, err)
		require.Equal(t, 2, value)
	})
}

func TestLoaderTakesAnyValueWithNilAccept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fn, loads := counter(nil)
		l := newLoader(t, 10, fn)

		for range 2 {
			value, err := l.Get(context.Background(), "key", WithAccept[int](nil))
			require.NoError(t, err)
			require.Equal(t, 1, value)
		}

		require.EqualValues(t, 1, loads.Load())
	})
}

func TestLoaderSharesLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		fn, loads := counter(release)
		l := newLoader(t, 10, fn)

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

func TestLoaderDoesNotCacheFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var (
			loads atomic.Int64
			fail  = errors.New("fail")
		)

		l := newLoader(t, 10, func(context.Context, string) (int, error) {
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

func TestLoaderCarriesOnLoadOnceStarterHasGone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		fn, loads := counter(release)
		l := newLoader(t, 10, fn)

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

func TestLoaderBoundsLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fn, _ := counter(make(chan struct{}))
		l := newLoader(t, 10, fn)

		start := time.Now()

		_, err := l.Get(context.Background(), "key")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, timeout, time.Since(start))
	})
}

func TestLoaderLoadsAgainForJoinerWhichRejects(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		fn, loads := counter(release)
		l := newLoader(t, 10, fn)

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

func TestLoaderEvictsLeastRecentlyUsed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var loads atomic.Int64

		l := newLoader(t, 2, func(_ context.Context, key string) (string, error) {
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
