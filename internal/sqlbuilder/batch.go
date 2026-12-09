package sqlbuilder

import (
	"sync"

	"github.com/upper/db/v4"
)

// BatchInserter provides a helper that can be used to do massive insertions in
// batches.
type BatchInserter struct {
	inserter *inserter
	size     int
	values   chan []interface{}
	failed   chan struct{}
	failOnce sync.Once
	err      error
}

func newBatchInserter(inserter *inserter, size int) *BatchInserter {
	if size < 1 {
		size = 1
	}
	b := &BatchInserter{
		inserter: inserter,
		size:     size,
		values:   make(chan []interface{}, size),
		failed:   make(chan struct{}),
	}
	return b
}

// Values pushes column values to be inserted as part of the batch. It discards
// calls made after a terminal error.
func (b *BatchInserter) Values(values ...interface{}) db.BatchInserter {
	select {
	case <-b.failed:
		return b
	default:
	}

	select {
	case <-b.failed:
	case b.values <- values:
	}
	return b
}

func (b *BatchInserter) nextQuery() *inserter {
	if b.Err() != nil {
		return nil
	}

	ins := &inserter{}
	*ins = *b.inserter
	i := 0
	for values := range b.values {
		i++
		ins = ins.Values(values...).(*inserter)
		if i == b.size {
			break
		}
	}
	if i == 0 {
		return nil
	}
	return ins
}

// NextResult is useful when using PostgreSQL and Returning(), it dumps the
// next slice of results to dst, which can mean having the IDs of all inserted
// elements in the batch.
func (b *BatchInserter) NextResult(dst interface{}) bool {
	clone := b.nextQuery()
	if clone == nil {
		return false
	}
	if err := clone.Iterator().All(dst); err != nil {
		b.fail(err)
		return false
	}
	return true
}

// Done means that no more elements are going to be added.
func (b *BatchInserter) Done() {
	close(b.values)
}

// Wait blocks until the whole batch is executed or the first error occurs.
func (b *BatchInserter) Wait() error {
	for {
		q := b.nextQuery()
		if q == nil {
			return b.Err()
		}
		if _, err := q.Exec(); err != nil {
			b.fail(err)
			return b.Err()
		}
	}
}

func (b *BatchInserter) fail(err error) {
	b.failOnce.Do(func() {
		// Publish the first error before waking producers.
		b.err = err
		close(b.failed)
	})
}

// Err returns the first error while executing the batch.
func (b *BatchInserter) Err() error {
	select {
	case <-b.failed:
		return b.err
	default:
		return nil
	}
}
