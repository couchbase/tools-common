package loader

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValue(t *testing.T) {
	var loads int

	v, err := NewValue(ttl, timeout, func(context.Context) (int, error) {
		loads++
		return loads, nil
	})
	require.NoError(t, err)

	value, err := v.Get(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, value)

	// Cached
	value, err = v.Get(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, value)

	// Rejected, so loaded again
	value, err = v.Get(context.Background(), WithAccept(func(value int) bool { return value > 1 }))
	require.NoError(t, err)
	require.Equal(t, 2, value)

	// Deleted, so loaded again
	v.Delete()

	value, err = v.Get(context.Background())
	require.NoError(t, err)
	require.Equal(t, 3, value)
}
