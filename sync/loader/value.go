package loader

import (
	"context"
	"time"
)

// Value caches a single value, sharing one load between concurrent callers; it's a Values with one key.
//
// NOTE: The cached value is shared between callers, so must be treated as read-only.
type Value[V any] struct {
	values *Values[struct{}, V]
}

// NewValue returns a Value which caches the value for ttl, loading it with fn bounded by timeout.
//
// NOTE: fn runs on a goroutine of its own, so a panic in it crashes the process; recover inside it if that matters.
func NewValue[V any](ttl, timeout time.Duration, fn func(ctx context.Context) (V, error)) (*Value[V], error) {
	values, err := NewValues(1, ttl, timeout, func(ctx context.Context, _ struct{}) (V, error) { return fn(ctx) })
	if err != nil {
		return nil, err
	}

	return &Value[V]{values: values}, nil
}

// Get returns the value, as per Values.Get.
func (v *Value[V]) Get(ctx context.Context, opts ...Option[V]) (V, error) {
	return v.values.Get(ctx, struct{}{}, opts...)
}

// Delete drops the cached value and its load in flight, as per Values.Delete.
func (v *Value[V]) Delete() {
	v.values.Delete(struct{}{})
}
