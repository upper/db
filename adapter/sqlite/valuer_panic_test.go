package sqlite_test

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	db "github.com/upper/db/v4"
	"github.com/upper/db/v4/adapter/sqlite"
)

const valuerPanicValue = "valuer panic"

// panickingValuer is a driver.Valuer whose Value method panics.
type panickingValuer struct{}

func (panickingValuer) Value() (driver.Value, error) {
	panic(valuerPanicValue)
}

// openValuerPanicDB opens a session on its own temporary database with the
// rows 1, 2 and 3. The caller closes it, unless a transaction is stuck on it.
func openValuerPanicDB(t *testing.T) db.Session {
	t.Helper()
	s, err := sqlite.Open(sqlite.ConnectionURL{Database: filepath.Join(t.TempDir(), "valuer_panic.db")})
	require.NoError(t, err)
	_, err = s.SQL().Exec("CREATE TABLE items (id INTEGER PRIMARY KEY)")
	require.NoError(t, err)
	_, err = s.SQL().Exec("INSERT INTO items VALUES (1), (2), (3)")
	require.NoError(t, err)
	return s
}

// runRecovering runs fn in a new goroutine and waits at most timeout for it.
// It returns the value fn panicked with and whether fn returned in time. The
// goroutine never calls t, so it may outlive the test.
func runRecovering(timeout time.Duration, fn func() error) (recovered interface{}, finished bool, err error) {
	type outcome struct {
		recovered interface{}
		err       error
	}
	done := make(chan outcome, 1)
	go func() {
		var o outcome
		defer func() {
			o.recovered = recover()
			done <- o
		}()
		o.err = fn()
	}()
	select {
	case o := <-done:
		return o.recovered, true, o.err
	case <-time.After(timeout):
		return nil, false, nil
	}
}

func countItems(t *testing.T, s db.Session) int {
	t.Helper()
	row, err := s.SQL().QueryRow("SELECT COUNT(*) FROM items")
	require.NoError(t, err)
	var count int
	require.NoError(t, row.Scan(&count))
	return count
}

func queryWithPanickingValuer(sess db.Session) error {
	var out []map[string]interface{}
	return sess.SQL().Select("*").From("items").
		Where(db.Cond{"id": panickingValuer{}}).
		All(&out)
}

// TestValuerPanicInTx checks how Tx handles a driver.Valuer that panics.
//
// Go's database/sql blocks (*sql.Tx).Rollback forever after a Value method
// panics while the arguments of a query on the transaction are converted:
// (*sql.DB).queryDC does not release the read lock taken by
// (*sql.Tx).grabConn. TxContext therefore bounds its rollback when the
// callback panics and then lets the panic continue (see rollbackWithin in
// internal/sqladapter and the TxContext documentation). The transaction's
// connection is not returned to the pool, so the query case leaves one
// goroutine, one connection and its temporary database open until the test
// binary exits.
func TestValuerPanicInTx(t *testing.T) {
	// Tx waits up to three seconds for the rollback after a panic; leave a
	// margin for a loaded machine.
	const mustFinish = 10 * time.Second

	t.Run("query outside a transaction propagates the panic", func(t *testing.T) {
		s := openValuerPanicDB(t)
		t.Cleanup(func() { require.NoError(t, s.Close()) })

		recovered, finished, _ := runRecovering(mustFinish, func() error {
			return queryWithPanickingValuer(s)
		})
		require.True(t, finished, "query outside a transaction blocked after a driver.Valuer panicked")
		require.Equal(t, valuerPanicValue, recovered)
		// database/sql does not return this connection to the pool; log it
		// instead of asserting so the test keeps passing after Go fixes it.
		t.Logf("connections in use after the panic: %d", s.Driver().(*sql.DB).Stats().InUse)
	})

	t.Run("query inside a transaction propagates the panic", func(t *testing.T) {
		s := openValuerPanicDB(t)

		recovered, finished, _ := runRecovering(mustFinish, func() error {
			return s.Tx(func(tx db.Session) error {
				if _, err := tx.SQL().Exec("INSERT INTO items VALUES (4)"); err != nil {
					return err
				}
				return queryWithPanickingValuer(tx)
			})
		})
		// The session stays open: its connection is held by the transaction
		// whose rollback is blocked, so closing it could block too.
		require.True(t, finished, "Tx did not return after a driver.Valuer panicked in a query")
		require.Equal(t, valuerPanicValue, recovered)
	})

	t.Run("exec inside a transaction propagates the panic and rolls back", func(t *testing.T) {
		s := openValuerPanicDB(t)
		t.Cleanup(func() { require.NoError(t, s.Close()) })

		recovered, finished, _ := runRecovering(mustFinish, func() error {
			return s.Tx(func(tx db.Session) error {
				if _, err := tx.SQL().Exec("INSERT INTO items VALUES (4)"); err != nil {
					return err
				}
				_, err := tx.SQL().DeleteFrom("items").
					Where(db.Cond{"id": panickingValuer{}}).
					Exec()
				return err
			})
		})
		require.True(t, finished, "exec inside a transaction blocked after a driver.Valuer panicked")
		require.Equal(t, valuerPanicValue, recovered)
		require.Equal(t, 3, countItems(t, s), "the transaction was not rolled back")
	})

	t.Run("other panic inside a transaction rolls back promptly", func(t *testing.T) {
		s := openValuerPanicDB(t)
		t.Cleanup(func() { require.NoError(t, s.Close()) })

		callbackPanic := errors.New("callback panic")
		start := time.Now()
		recovered, finished, _ := runRecovering(mustFinish, func() error {
			return s.Tx(func(tx db.Session) error {
				if _, err := tx.SQL().Exec("INSERT INTO items VALUES (4)"); err != nil {
					return err
				}
				panic(callbackPanic)
			})
		})
		require.True(t, finished, "Tx did not return after its callback panicked")
		require.Less(t, time.Since(start), 2*time.Second, "the rollback waited for its time limit")
		require.Equal(t, callbackPanic, recovered)
		require.Equal(t, 3, countItems(t, s), "the transaction was not rolled back")
	})

	t.Run("error inside a transaction rolls back", func(t *testing.T) {
		s := openValuerPanicDB(t)
		t.Cleanup(func() { require.NoError(t, s.Close()) })

		callbackErr := errors.New("callback error")
		recovered, finished, err := runRecovering(mustFinish, func() error {
			return s.Tx(func(tx db.Session) error {
				if _, err := tx.SQL().Exec("INSERT INTO items VALUES (4)"); err != nil {
					return err
				}
				return callbackErr
			})
		})
		require.True(t, finished, "Tx did not return after its callback failed")
		require.Nil(t, recovered)
		require.ErrorIs(t, err, callbackErr)
		require.Equal(t, 3, countItems(t, s), "the transaction was not rolled back")
	})
}
