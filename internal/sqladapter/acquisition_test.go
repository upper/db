package sqladapter

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	db "github.com/upper/db/v4"
)

type acquisitionConnector struct {
	begin func(context.Context, driver.TxOptions) (driver.Tx, error)
}

func (c acquisitionConnector) Connect(context.Context) (driver.Conn, error) {
	return acquisitionConn{begin: c.begin}, nil
}

func (acquisitionConnector) Driver() driver.Driver { return nil }

type acquisitionConn struct {
	driver.Conn
	begin func(context.Context, driver.TxOptions) (driver.Tx, error)
}

func (c acquisitionConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	return c.begin(ctx, opts)
}

func (acquisitionConn) Close() error { return nil }

type acquisitionTx struct{}

func (acquisitionTx) Commit() error   { return nil }
func (acquisitionTx) Rollback() error { return nil }

type acquisitionAdapter struct {
	AdapterSession
}

var errAcquisitionLimit = errors.New("test connection limit")

func (acquisitionAdapter) Err(err error) error {
	if err == errAcquisitionLimit {
		return db.ErrTooManyClients
	}
	return err
}

func (acquisitionAdapter) LookupName(Session) (string, error) { return "", nil }

func newAcquisitionSession(t *testing.T, begin func(context.Context, driver.TxOptions) (driver.Tx, error)) Session {
	t.Helper()
	pool := sql.OpenDB(acquisitionConnector{begin: begin})
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Error(err)
		}
	})
	sess := NewSession(nil, acquisitionAdapter{})
	if err := sess.BindDB(pool); err != nil {
		t.Fatal(err)
	}
	return sess
}

func acquireAndRollback(sess Session) error {
	tx, err := sess.NewTransaction(context.Background(), nil)
	if err != nil {
		return err
	}
	defer tx.Close()
	return tx.Rollback()
}

func TestTransactionAcquisitionPoolIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan int, 3)
		release := make(chan struct{})
		var calls atomic.Int32
		poolA := newAcquisitionSession(t, func(context.Context, driver.TxOptions) (driver.Tx, error) {
			call := calls.Add(1)
			started <- int(call)
			if call == 1 {
				<-release
			}
			return acquisitionTx{}, nil
		})
		poolB := newAcquisitionSession(t, func(context.Context, driver.TxOptions) (driver.Tx, error) {
			return acquisitionTx{}, nil
		})

		clone, err := poolA.NewClone(acquisitionAdapter{}, false)
		if err != nil {
			t.Fatal(err)
		}
		bound := NewSession(nil, acquisitionAdapter{})
		if err := bound.BindDB(poolA.DB()); err != nil {
			t.Fatal(err)
		}
		finished := make(chan error, 3)
		go func() { finished <- acquireAndRollback(poolA) }()
		<-started
		go func() { finished <- acquireAndRollback(clone) }()
		synctest.Wait()
		go func() { finished <- acquireAndRollback(bound) }()
		synctest.Wait()

		other := make(chan error, 1)
		go func() { other <- acquireAndRollback(poolB) }()
		synctest.Wait()
		select {
		case err := <-other:
			if err != nil {
				t.Error(err)
			}
		default:
			t.Error("independent pool could not acquire while the first callback was blocked")
		}
		select {
		case <-started:
			t.Error("a second callback entered the same pool before it was released")
		default:
		}

		close(release)
		for range 3 {
			if err := <-finished; err != nil {
				t.Error(err)
			}
		}
	})
}

func TestTransactionAcquisitionPoolIsolationDuringBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attempts atomic.Int32
		poolA := newAcquisitionSession(t, func(context.Context, driver.TxOptions) (driver.Tx, error) {
			if attempts.Add(1) == 1 {
				return nil, errAcquisitionLimit
			}
			return acquisitionTx{}, nil
		})
		poolB := newAcquisitionSession(t, func(context.Context, driver.TxOptions) (driver.Tx, error) {
			return acquisitionTx{}, nil
		})

		finished := make(chan error, 1)
		go func() { finished <- acquireAndRollback(poolA) }()
		synctest.Wait()
		if attempts := attempts.Load(); attempts != 1 {
			t.Errorf("attempts before backoff elapsed = %d, want 1", attempts)
		}
		other := make(chan error, 1)
		go func() { other <- acquireAndRollback(poolB) }()
		synctest.Wait()
		select {
		case err := <-other:
			if err != nil {
				t.Error(err)
			}
		default:
			t.Error("independent pool could not acquire during the first pool's backoff")
		}
		if err := <-finished; err != nil {
			t.Error(err)
		}
		if attempts := attempts.Load(); attempts != 2 {
			t.Errorf("attempts after backoff = %d, want 2", attempts)
		}
	})
}

func TestTransactionAcquisitionRetryPolicy(t *testing.T) {
	unexpected := errors.New("unexpected driver error")
	for _, tc := range []struct {
		name       string
		driverErr  error
		wantErr    error
		wantTries  int
		wantBudget bool
	}{
		{name: "immediate success", wantTries: 1},
		{name: "non-retryable error", driverErr: unexpected, wantErr: unexpected, wantTries: 1},
		{name: "retry budget exhausted", driverErr: errAcquisitionLimit, wantErr: db.ErrGivingUpTryingToConnect, wantBudget: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var attempts int
				sess := newAcquisitionSession(t, func(context.Context, driver.TxOptions) (driver.Tx, error) {
					attempts++
					if tc.driverErr != nil {
						return nil, tc.driverErr
					}
					return acquisitionTx{}, nil
				})
				start := time.Now()
				if err := acquireAndRollback(sess); err != tc.wantErr {
					t.Errorf("acquisition error = %v, want %v", err, tc.wantErr)
				}
				if tc.wantBudget {
					if elapsed := time.Since(start); attempts < 2 || elapsed < 5*time.Second || elapsed >= 6*time.Second {
						t.Errorf("retry budget exhausted after %d attempts in %s, want successive attempts within the retry budget and final backoff", attempts, elapsed)
					}
				} else if attempts != tc.wantTries {
					t.Errorf("driver attempts = %d, want %d", attempts, tc.wantTries)
				}
			})
		})
	}
}
