// Package immutable replays shared chains of builder operations onto fresh state.
package immutable

// Immutable is a node in a persistent chain. The root supplies the initial
// state. Each subsequent node applies one operation to that state.
type Immutable interface {
	// Prev returns the previous node, or nil at the root.
	Prev() Immutable
	// Fn applies this node's operation to the current build. For concurrent
	// reuse it must not modify shared captures. Caller-owned maps and slices
	// captured by a builder remain caller-owned.
	Fn(any) error
	// Base returns fresh initial state for each build.
	Base() any
}

// FastForward applies the operations from oldest to newest. If the last
// operation fails, it returns the partial state and the error. If an earlier
// operation fails, it returns nil and that error.
func FastForward(curr Immutable) (any, error) {
	var frames []Immutable
	for prev := curr.Prev(); prev != nil; prev = curr.Prev() {
		frames = append(frames, curr)
		curr = prev
	}

	state := curr.Base()
	for i := len(frames) - 1; i >= 0; i-- {
		if err := frames[i].Fn(state); err != nil {
			if i == 0 {
				return state, err
			}
			return nil, err
		}
	}
	return state, nil
}
