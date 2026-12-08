package sqladapter

import (
	"container/list"
	"context"
	"database/sql"
	"sync"
)

// acquisitionGate queues connection attempts in arrival order. The first
// entry owns the gate, and its channel is closed to grant that turn.
type acquisitionGate struct {
	mu    sync.Mutex
	queue list.List
}

func (gate *acquisitionGate) acquire(ctx context.Context) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	ready := make(chan struct{})
	gate.mu.Lock()
	entry := gate.queue.PushBack(ready)
	if gate.queue.Front() == entry {
		close(ready)
	}
	gate.mu.Unlock()

	release := func() {
		gate.mu.Lock()
		defer gate.mu.Unlock()
		wasFirst := gate.queue.Front() == entry
		gate.queue.Remove(entry)
		if next := gate.queue.Front(); wasFirst && next != nil {
			close(next.Value.(chan struct{}))
		}
	}

	select {
	case <-ready:
	case <-ctx.Done():
	}
	if err := ctx.Err(); err != nil {
		release()
		return nil, err
	}
	return release, nil
}

type poolGate struct {
	acquisitionGate
	users int
}

// Keep entries only while an acquisition is active or queued. Sessions
// separately bound to the same pool share it without keeping that pool alive.
var poolGates = struct {
	sync.Mutex
	entries map[*sql.DB]*poolGate
}{entries: make(map[*sql.DB]*poolGate)}

func acquirePoolGate(pool *sql.DB) *poolGate {
	poolGates.Lock()
	defer poolGates.Unlock()

	gate := poolGates.entries[pool]
	if gate == nil {
		gate = &poolGate{}
		poolGates.entries[pool] = gate
	}
	gate.users++
	return gate
}

func releasePoolGate(pool *sql.DB, gate *poolGate) {
	poolGates.Lock()
	defer poolGates.Unlock()

	gate.users--
	if gate.users == 0 {
		delete(poolGates.entries, pool)
	}
}
