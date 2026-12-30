package sqladapter

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	db "github.com/upper/db/v4"
)

// panicRollbackConn is a minimal driver connection. It implements neither
// driver.NamedValueChecker nor driver.ColumnConverter, so database/sql
// converts arguments itself and calls driver.Valuer.Value.
type panicRollbackConn struct {
	rollbacks *atomic.Int32
}

type panicRollbackConnector struct{ rollbacks *atomic.Int32 }

func (c panicRollbackConnector) Connect(context.Context) (driver.Conn, error) {
	return panicRollbackConn(c), nil
}

func (panicRollbackConnector) Driver() driver.Driver { return nil }

func (panicRollbackConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (panicRollbackConn) Close() error                        { return nil }
func (c panicRollbackConn) Begin() (driver.Tx, error)         { return panicRollbackTx(c), nil }

func (panicRollbackConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return panicRollbackRows{}, nil
}

func (panicRollbackConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(0), nil
}

type panicRollbackTx struct{ rollbacks *atomic.Int32 }

func (panicRollbackTx) Commit() error { return nil }

func (tx panicRollbackTx) Rollback() error {
	tx.rollbacks.Add(1)
	return nil
}

type panicRollbackRows struct{}

func (panicRollbackRows) Columns() []string         { return []string{"a"} }
func (panicRollbackRows) Close() error              { return nil }
func (panicRollbackRows) Next([]driver.Value) error { return io.EOF }

type panickingValuer struct{}

func (panickingValuer) Value() (driver.Value, error) { panic("valuer panic") }

// TestTxContextBoundsRollbackAfterPanic checks that TxContext returns control
// when its callback panics, including when database/sql blocks the rollback
// after a driver.Valuer panicked in a query (see rollbackWithin), and that it
// re-raises the callback's original panic value.
func TestTxContextBoundsRollbackAfterPanic(t *testing.T) {
	previous := panicRollbackTimeout
	panicRollbackTimeout = 50 * time.Millisecond
	t.Cleanup(func() { panicRollbackTimeout = previous })

	callbackPanic := errors.New("callback panic")
	callbackErr := errors.New("callback error")

	for _, tc := range []struct {
		name string
		fn   func(tx *sql.Tx) error
		// wantPanic is the value TxContext must panic with; nil means no panic.
		wantPanic interface{}
		// wantRollback is whether the driver's Rollback must have run.
		wantRollback bool
	}{
		{
			// The rollback stays blocked in database/sql, so the driver's
			// Rollback is never called.
			name: "valuer panic in query",
			fn: func(tx *sql.Tx) error {
				_, err := tx.Query("q", panickingValuer{})
				return err
			},
			wantPanic: "valuer panic",
		},
		{
			name: "valuer panic in exec",
			fn: func(tx *sql.Tx) error {
				_, err := tx.Exec("q", panickingValuer{})
				return err
			},
			wantPanic:    "valuer panic",
			wantRollback: true,
		},
		{
			name:         "callback panic",
			fn:           func(*sql.Tx) error { panic(callbackPanic) },
			wantPanic:    callbackPanic,
			wantRollback: true,
		},
		{
			name:         "callback error",
			fn:           func(*sql.Tx) error { return callbackErr },
			wantRollback: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var rollbacks atomic.Int32
			pool := sql.OpenDB(panicRollbackConnector{rollbacks: &rollbacks})
			sess := NewSession(nil, transactionContextAdapter{})
			if err := sess.BindDB(pool); err != nil {
				t.Fatal(err)
			}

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
				o.err = sess.TxContext(context.Background(), func(tx db.Session) error {
					return tc.fn(tx.(Session).Transaction())
				}, nil)
			}()

			var o outcome
			select {
			case o = <-done:
			case <-time.After(5 * time.Second):
				// Leave the pool open: closing it could wait for the stuck
				// transaction.
				t.Fatal("TxContext did not return after its callback panicked")
			}
			t.Cleanup(func() {
				if err := pool.Close(); err != nil {
					t.Error(err)
				}
			})

			if o.recovered != tc.wantPanic {
				t.Errorf("TxContext panicked with %#v, want %#v", o.recovered, tc.wantPanic)
			}
			if tc.wantPanic == nil && !errors.Is(o.err, callbackErr) {
				t.Errorf("TxContext error = %v, want %v", o.err, callbackErr)
			}
			if got := rollbacks.Load() > 0; got != tc.wantRollback {
				t.Errorf("driver rollback called = %v, want %v", got, tc.wantRollback)
			}
		})
	}
}
