package loader

// Option configures a call to get a value.
type Option[V any] func(*options[V])

// options holds a call's optional behaviour.
type options[V any] struct {
	// accept reports whether a value is fresh enough for the call.
	accept AcceptFunc[V]
}

// newOptions returns the default options, with the given options applied.
func newOptions[V any](opts ...Option[V]) options[V] {
	// Any value is fresh enough unless the call says otherwise
	o := options[V]{
		accept: func(V) bool { return true },
	}

	for _, opt := range opts {
		opt(&o)
	}

	return o
}

// WithAccept loads the value again when accept rejects the cached one, or the one loaded by a call which started
// before this one. By default, or when accept is nil, any value is taken.
func WithAccept[V any](accept AcceptFunc[V]) Option[V] {
	return func(o *options[V]) {
		if accept == nil {
			return
		}

		o.accept = accept
	}
}
