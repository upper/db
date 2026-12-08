package sqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	db "github.com/upper/db/v4"
)

func openTransactionTestDB(t *testing.T) (db.Session, *sql.DB) {
	t.Helper()
	sess, err := Open(ConnectionURL{Database: filepath.Join(t.TempDir(), "tx.db")})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sess.Close()) })

	driver := sess.Driver().(*sql.DB)
	_, err = driver.Exec("CREATE TABLE entries (id INTEGER PRIMARY KEY, value TEXT)")
	require.NoError(t, err)
	return sess, driver
}

func TestTxContextFinishesOwnedTransaction(t *testing.T) {
	sess, driver := openTransactionTestDB(t)
	ctx := context.Background()
	errCallback := errors.New("callback stopped")
	callback := func(value string, finish func(db.Session) error) func(db.Session) error {
		return func(tx db.Session) error {
			if _, err := tx.SQL().Exec("INSERT INTO entries (value) VALUES (?)", value); err != nil {
				return err
			}
			return finish(tx)
		}
	}

	err := sess.TxContext(ctx, callback("committed", func(db.Session) error { return nil }), nil)
	require.NoError(t, err)
	require.Zero(t, driver.Stats().InUse)

	err = sess.TxContext(ctx, callback("error", func(db.Session) error { return errCallback }), nil)
	require.ErrorIs(t, err, errCallback)
	require.Zero(t, driver.Stats().InUse)

	require.PanicsWithValue(t, errCallback, func() {
		_ = sess.TxContext(ctx, callback("panic", func(tx db.Session) error {
			// Closing the wrapper must not prevent cleanup of the owned transaction.
			require.NoError(t, tx.Close())
			panic(errCallback)
		}), nil)
	})
	require.Zero(t, driver.Stats().InUse)

	var count int
	var value string
	require.NoError(t, driver.QueryRow("SELECT COUNT(*), MIN(value) FROM entries").Scan(&count, &value))
	require.Equal(t, 1, count)
	require.Equal(t, "committed", value)
}

const transactionScanPanic = "test scan interrupted"

type transactionScanValue string

func (v transactionScanValue) ConvertValue(value interface{}) interface {
	sql.Scanner
	driver.Valuer
} {
	// A pointer is passed when preparing the scan destination after the write.
	if _, scanning := value.(*transactionScanValue); scanning {
		panic(transactionScanPanic)
	}
	return &sql.NullString{String: string(v), Valid: true}
}

type transactionEntry struct {
	ID    int                  `db:"id"`
	Value transactionScanValue `db:"value"`
}

func TestReturningHelpersFinishOwnedTransactions(t *testing.T) {
	sess, driver := openTransactionTestDB(t)
	entries := sess.Collection("entries")
	type entry struct {
		ID    int    `db:"id"`
		Value string `db:"value"`
	}

	committed := entry{ID: 1, Value: "original"}
	require.NoError(t, entries.InsertReturning(&committed))
	committed.Value = "updated"
	require.NoError(t, entries.UpdateReturning(&committed))
	require.Zero(t, driver.Stats().InUse)

	require.Error(t, entries.InsertReturning(&entry{ID: 1, Value: "duplicate"}))
	require.Zero(t, driver.Stats().InUse)
	require.ErrorIs(t, entries.UpdateReturning(&entry{ID: 2, Value: "missing"}), db.ErrNoMoreRows)
	require.Zero(t, driver.Stats().InUse)

	require.PanicsWithValue(t, transactionScanPanic, func() {
		require.NoError(t, entries.InsertReturning(&transactionEntry{ID: 2, Value: "rolled back"}))
	})
	require.Zero(t, driver.Stats().InUse)

	require.PanicsWithValue(t, transactionScanPanic, func() {
		require.NoError(t, entries.UpdateReturning(&transactionEntry{ID: 1, Value: "rolled back"}))
	})
	require.Zero(t, driver.Stats().InUse)

	var count int
	var value string
	require.NoError(t, driver.QueryRow("SELECT COUNT(*), MIN(value) FROM entries").Scan(&count, &value))
	require.Equal(t, 1, count)
	require.Equal(t, "updated", value)
}

func TestReturningHelpersLeaveCallerTransactionUsable(t *testing.T) {
	_, driver := openTransactionTestDB(t)
	tx, err := driver.Begin()
	require.NoError(t, err)
	defer tx.Rollback()
	wrapper, err := NewTx(tx)
	require.NoError(t, err)
	entries := wrapper.Collection("entries")

	require.PanicsWithValue(t, transactionScanPanic, func() {
		require.NoError(t, entries.InsertReturning(&transactionEntry{ID: 1, Value: "inserted"}))
	})
	require.PanicsWithValue(t, transactionScanPanic, func() {
		require.NoError(t, entries.UpdateReturning(&transactionEntry{ID: 1, Value: "updated"}))
	})
	require.NoError(t, wrapper.Close())

	var value string
	require.NoError(t, tx.QueryRow("SELECT value FROM entries WHERE id = 1").Scan(&value))
	require.Equal(t, "updated", value)
	require.NoError(t, tx.Rollback())
	require.Zero(t, driver.Stats().InUse)

	var count int
	require.NoError(t, driver.QueryRow("SELECT COUNT(*) FROM entries").Scan(&count))
	require.Zero(t, count)
}
