package immutable

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

type step struct {
	prev  *step
	value int
	err   error
	calls int
}

func (s *step) Prev() Immutable {
	if s == nil {
		return nil
	}
	return s.prev
}

func (s *step) Base() any { return new([]int) }

func (s *step) Fn(in any) error {
	s.calls++
	values := in.(*[]int)
	*values = append(*values, s.value)
	return s.err
}

func TestFastForwardBranches(t *testing.T) {
	var root *step
	state, err := FastForward(root)
	require.NoError(t, err)
	require.Empty(t, *state.(*[]int))

	base := &step{value: 1}
	left := &step{prev: base, value: 2}
	right := &step{prev: base, value: 3}
	for _, tc := range []struct {
		node *step
		want []int
	}{{left, []int{1, 2}}, {right, []int{1, 3}}, {base, []int{1}}, {left, []int{1, 2}}} {
		state, err := FastForward(tc.node)
		require.NoError(t, err)
		values := state.(*[]int)
		require.Equal(t, tc.want, *values)
		(*values)[0] = -1
	}
}

func TestFastForwardError(t *testing.T) {
	failure := errors.New("step failed")
	bad := &step{prev: &step{value: 1}, value: 2, err: failure}
	state, err := FastForward(bad)
	require.ErrorIs(t, err, failure)
	require.Equal(t, []int{1, 2}, *state.(*[]int))

	child := &step{prev: bad, value: 3, err: errors.New("unexpected child operation")}
	state, err = FastForward(child)
	require.ErrorIs(t, err, failure)
	require.Nil(t, state)
	require.Zero(t, child.calls)
}

func TestFastForwardLongChain(t *testing.T) {
	const length = 10000
	var tail *step
	for i := range length {
		tail = &step{prev: tail, value: i}
	}
	state, err := FastForward(tail)
	require.NoError(t, err)
	values := *state.(*[]int)
	require.Len(t, values, length)
	for i, value := range values {
		require.Equal(t, i, value)
	}
}
