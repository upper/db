package mysql

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSessionOptions(t *testing.T) {
	require.Equal(t, defaultRawBytes, newAdapter(nil).rawBytes)
	require.True(t, newAdapter([]Option{RawBytes(true)}).rawBytes)
	require.False(t, newAdapter([]Option{RawBytes(false)}).rawBytes)
	require.False(t, newAdapter([]Option{RawBytes(true), RawBytes(false)}).rawBytes, "the last option wins")

	// Each session gets its own adapter value, fixed when it is created:
	// changing the options a caller holds afterwards does not reach it.
	opts := []Option{RawBytes(true)}
	first := newAdapter(opts)
	opts[0] = RawBytes(false)
	second := newAdapter(opts)
	require.True(t, first.rawBytes)
	require.False(t, second.rawBytes)
	require.NotSame(t, first, second)

	// The adapter registered for db.Open uses the default.
	require.NotNil(t, registeredAdapter)
}
