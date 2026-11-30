// Package loader shares the loading and caching of values between concurrent callers.
package loader

import (
	"context"
	"fmt"
	"sync"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"golang.org/x/sync/singleflight"
)

// Loader caches the value for each key.
//
// Deprecated: Use Values.
type Loader[K comparable, V any] = Values[K, V]

// New returns a loader which caches up to size values for ttl, loading them with fn bounded by timeout.
//
// Deprecated: Use NewValues.
func New[K comparable, V any](size int, ttl, timeout time.Duration, fn Func[K, V]) (*Loader[K, V], error) {
	return NewValues(size, ttl, timeout, fn)
}

// Func loads the value for a key.
type Func[K comparable, V any] func(ctx context.Context, key K) (V, error)

// AcceptFunc reports whether a value is fresh enough for a caller, for example because it holds an item the caller
// knows exists. A rejected value is loaded again.
type AcceptFunc[V any] func(value V) bool

// Values caches the value for each key, sharing one load between the concurrent callers for a key, so a burst of calls
// costs one load rather than one each. A failed load is not cached.
//
// NOTE: The cached value is shared between callers, so must be treated as read-only.
type Values[K comparable, V any] struct {
	// ttl is how long a value is cached, from the start of its load.
	ttl time.Duration

	// timeout bounds each load, which outlives the call which started it.
	timeout time.Duration

	// fn loads each value.
	fn Func[K, V]

	// cache holds the cached value for each key, evicting the least recently used when full.
	cache *lru.Cache[K, entry[V]]

	// group shares the load in flight for each key.
	group singleflight.Group

	// mu guards caching a loaded value against a concurrent delete.
	mu sync.Mutex

	// deletes counts the deletes, so a load which started before one doesn't cache its value.
	deletes uint64
}

// NewValues returns a Values which caches up to size values for ttl, loading them with fn bounded by timeout.
//
// NOTE: fn runs on a goroutine of its own, so a panic in it crashes the process; recover inside it if that matters.
func NewValues[K comparable, V any](size int, ttl, timeout time.Duration, fn Func[K, V]) (*Values[K, V], error) {
	cache, err := lru.New[K, entry[V]](size)
	if err != nil {
		return nil, fmt.Errorf("failed to create cache: %w", err)
	}

	l := Values[K, V]{
		ttl:     ttl,
		timeout: timeout,
		fn:      fn,
		cache:   cache,
	}

	return &l, nil
}

// Get returns the value for the key, from the cache when it holds a fresh enough one and from a load otherwise.
//
// A load runs on the context of the call which started it, without its cancellation, as other calls wait on it. A call
// whose context is done stops waiting, but the load carries on for the others.
//
// A call which joins a load started before it, and rejects its value, loads once more, as the value may predate what
// the call needs.
func (l *Values[K, V]) Get(ctx context.Context, key K, opts ...Option[V]) (V, error) {
	o := newOptions(opts...)

	if value, ok := l.cached(key, o.accept); ok {
		return value, nil
	}

	value, started, err := l.load(ctx, key)
	if err != nil {
		return *new(V), err
	}

	if started || o.accept(value) {
		return value, nil
	}

	// The joined load was gone from the flight before it finished, so any load in flight now started after this call.
	// Whether this call starts it or joins it doesn't matter, as either way its value is the freshest to be had.
	value, _, err = l.load(ctx, key)

	return value, err
}

// cached returns the key's cached value, when it hasn't expired and accept takes it.
func (l *Values[K, V]) cached(key K, accept AcceptFunc[V]) (V, bool) {
	e, ok := l.cache.Get(key)

	// Never loaded successfully, or evicted
	if !ok {
		return *new(V), false
	}

	// Expired, so may be stale for any caller; it's replaced by the next load
	if time.Since(e.at) >= l.ttl {
		return *new(V), false
	}

	// Fresh, but may predate what this caller needs
	if !accept(e.value) {
		return *new(V), false
	}

	return e.value, true
}

// load joins the key's load in flight, or starts one, returning its value and whether this call started it.
func (l *Values[K, V]) load(ctx context.Context, key K) (V, bool, error) {
	// Only the call which starts the load runs the function, and the result is sent after it returns, so reading this
	// once the result is in doesn't race
	var started bool

	ch := l.group.DoChan(groupKey(key), func() (any, error) {
		started = true
		return l.run(context.WithoutCancel(ctx), key)
	})

	select {
	case <-ctx.Done():
		return *new(V), false, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return *new(V), false, res.Err
		}

		// Checked so a nil interface value comes back as the zero value, rather than panicking
		value, _ := res.Val.(V)

		return value, started, nil
	}
}

// run loads the key's value, caching it on success. The group drops the key before waking the callers, so a caller
// which loads again starts a new load.
func (l *Values[K, V]) run(ctx context.Context, key K) (V, error) {
	ctx, cancel := context.WithTimeout(ctx, l.timeout)
	defer cancel()

	l.mu.Lock()
	deletes := l.deletes
	l.mu.Unlock()

	at := time.Now()

	value, err := l.fn(ctx, key)
	if err != nil {
		return *new(V), err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	// Deleted while loading, so the value may predate the delete; the callers still get it, but it isn't cached
	if l.deletes != deletes {
		return value, nil
	}

	l.cache.Add(key, entry[V]{value: value, at: at})

	return value, nil
}

// Delete drops the key's cached value and its load in flight, so the next call for the key loads it again. A load in
// flight still returns its value to the calls waiting on it, but doesn't cache it.
func (l *Values[K, V]) Delete(key K) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.deletes++
	l.cache.Remove(key)
	l.group.Forget(groupKey(key))
}

// groupKey returns the key for the group, which takes string keys; the Go-syntax form keeps distinct keys distinct, as
// strings within it are quoted.
func groupKey[K comparable](key K) string {
	return fmt.Sprintf("%#v", key)
}
