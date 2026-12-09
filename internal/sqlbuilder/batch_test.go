package sqlbuilder

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
	"github.com/upper/db/v4/internal/sqladapter/exql"
)

type batchTestDB struct {
	exprDB
	err      error
	executed [][]interface{}
	queried  [][]interface{}
}

func (s *batchTestDB) Context() context.Context {
	return context.Background()
}

func (s *batchTestDB) StatementExec(_ context.Context, _ *exql.Statement, args ...interface{}) (sql.Result, error) {
	s.executed = append(s.executed, args)
	return nil, s.err
}

func (s *batchTestDB) StatementQuery(_ context.Context, _ *exql.Statement, args ...interface{}) (*sql.Rows, error) {
	s.queried = append(s.queried, args)
	return nil, s.err
}

func TestBatchWaitStopsOnError(t *testing.T) {
	s := &batchTestDB{err: errors.New("statement execution failed")}
	b := &sqlBuilder{sess: s}
	batch := b.InsertInto("items").Columns("name").Batch(1)

	batch.Values("first")
	require.ErrorIs(t, batch.Wait(), s.err)
	require.ErrorIs(t, batch.Err(), s.err)

	batch.Values("discarded")
	batch.Done()
	require.ErrorIs(t, batch.Wait(), s.err)
	require.Equal(t, [][]interface{}{{"first"}}, s.executed)
}

func TestBatchNextResultStopsOnError(t *testing.T) {
	s := &batchTestDB{err: errors.New("statement query failed")}
	b := &sqlBuilder{sess: s}
	batch := b.InsertInto("items").Columns("name").Returning("id").Batch(1)

	batch.Values("first")
	var ids []int
	require.False(t, batch.NextResult(&ids))
	require.ErrorIs(t, batch.Err(), s.err)

	batch.Values("discarded")
	batch.Done()
	require.False(t, batch.NextResult(&ids))
	require.ErrorIs(t, batch.Wait(), s.err)
	require.Equal(t, [][]interface{}{{"first"}}, s.queried)
	require.Empty(t, s.executed)
}

func TestBatchCancellationReleasesProducer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		batch := newBatchInserter(&inserter{}, 1)
		batch.Values("buffered")

		finished := make(chan struct{})
		go func() {
			batch.Values("pending")
			batch.Done()
			close(finished)
		}()
		synctest.Wait()

		firstErr := errors.New("batch cancelled")
		batch.fail(firstErr)
		<-finished

		batch.fail(errors.New("secondary error"))
		require.ErrorIs(t, batch.Err(), firstErr)
	})
}

func TestBatchWaitExecutesAllBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &batchTestDB{}
		b := &sqlBuilder{sess: s}
		batch := b.InsertInto("items").Columns("name").Batch(2)

		go func() {
			defer batch.Done()
			for _, name := range []string{"one", "two", "three", "four", "five"} {
				batch.Values(name)
			}
		}()

		require.NoError(t, batch.Wait())
		require.NoError(t, batch.Err())
		require.Equal(t, [][]interface{}{{"one", "two"}, {"three", "four"}, {"five"}}, s.executed)
	})
}
