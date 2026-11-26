package loader

import "time"

// entry is a cached value.
type entry[V any] struct {
	// value is the loaded value.
	value V

	// at is when the value's load started.
	at time.Time
}
