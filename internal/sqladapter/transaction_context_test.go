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

type transactionContextKey struct{}

var errTransactionRetry = errors.New("test serialization failure")

type transactionContextAdapter struct {
	acquisitionAdapter
}

func (a transactionContextAdapter) Err(err error) error {
	if err == errTransactionRetry {
		return db.ErrTransactionAborted
	}
	return a.acquisitionAdapter.Err(err)
}

func (transactionContextAdapter) PrimaryKeys(Session, string) ([]string, error) {
	return []string{"id"}, nil
}

func (transactionContextAdapter) NewCollection() CollectionAdapter {
	return struct{ CollectionAdapter }{}
}

func TestNewTransactionStopsPendingBegin(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		name, wantErr := "cancel", context.Canceled
		if deadline {
			name, wantErr = "deadline", context.DeadlineExceeded
		}

		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				started := make(chan struct{})
				release := make(chan struct{})
				sess := newAcquisitionSession(t, func(ctx context.Context, _ driver.TxOptions) (driver.Tx, error) {
					close(started)
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-release:
						return acquisitionTx{}, nil
					}
				})

				var ctx context.Context
				var cancel context.CancelFunc
				if deadline {
					ctx, cancel = context.WithTimeout(context.Background(), time.Second)
				} else {
					ctx, cancel = context.WithCancel(context.Background())
				}
				defer cancel()

				done := make(chan error, 1)
				go func() { done <- beginWithContext(sess, ctx) }()

				<-started
				if deadline {
					time.Sleep(time.Second)
				} else {
					cancel()
				}
				synctest.Wait()

				select {
				case err := <-done:
					if !errors.Is(err, wantErr) {
						t.Errorf("begin error = %v, want %v", err, wantErr)
					}
				default:
					t.Error("driver BeginTx did not stop when the caller context ended")
					close(release)
					<-done
				}
			})
		})
	}
}

func TestNewTransactionSkipsCanceledPoolWaiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		starts := make(chan int, 4)
		release := make(chan struct{})
		sess := newAcquisitionSession(t, func(ctx context.Context, _ driver.TxOptions) (driver.Tx, error) {
			id, _ := ctx.Value(transactionContextKey{}).(int)
			starts <- id
			if id == 1 {
				<-release
			}
			return acquisitionTx{}, nil
		})

		waiter := func(id int) (context.CancelFunc, <-chan error) {
			ctx, cancel := context.WithCancel(context.WithValue(context.Background(), transactionContextKey{}, id))
			done := make(chan error, 1)
			go func() { done <- beginWithContext(sess, ctx) }()
			synctest.Wait()
			return cancel, done
		}
		firstCancel, first := waiter(1)
		defer firstCancel()
		if id := <-starts; id != 1 {
			t.Errorf("first driver attempt = %d, want 1", id)
		}
		secondCancel, second := waiter(2)
		thirdCancel, third := waiter(3)
		defer thirdCancel()
		fourthCancel, fourth := waiter(4)
		defer fourthCancel()

		secondCancel()
		synctest.Wait()
		select {
		case err := <-second:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("queued error = %v, want context.Canceled", err)
			}
		default:
			t.Error("cancelled waiter remained blocked behind the first transaction")
		}

		close(release)
		for _, done := range []<-chan error{first, third, fourth} {
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
		if got := len(starts); got != 2 {
			t.Errorf("driver attempts after releasing the first transaction = %d, want 2", got)
		}
		close(starts)
		for _, want := range []int{3, 4} {
			if id := <-starts; id != want {
				t.Errorf("next driver attempt = %d, want %d", id, want)
			}
		}
	})
}

func TestTransactionCancellationStopsRetryWaits(t *testing.T) {
	for _, name := range []string{"connection acquisition", "transaction replay"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				var attempts atomic.Int32
				sess := newAcquisitionSession(t, func(context.Context, driver.TxOptions) (driver.Tx, error) {
					attempts.Add(1)
					if name == "connection acquisition" {
						return nil, errAcquisitionLimit
					}
					return acquisitionTx{}, nil
				})
				sess.(*sessionWithContext).adapter = transactionContextAdapter{}
				sess.(*sessionWithContext).Settings = db.NewSettings()
				sess.SetMaxTransactionRetries(3)

				done := make(chan error, 1)
				go func() {
					done <- sess.TxContext(ctx, func(db.Session) error { return errTransactionRetry }, nil)
				}()
				synctest.Wait()
				if got := attempts.Load(); got != 1 {
					t.Errorf("attempts before cancellation = %d, want 1", got)
				}

				cancel()
				synctest.Wait()
				if err := <-done; !errors.Is(err, context.Canceled) {
					t.Errorf("retry returned %v, want context.Canceled", err)
				}
				if elapsed := time.Since(start); elapsed != 0 {
					t.Errorf("cancellation waited for retry delay (%s)", elapsed)
				}
				if got := attempts.Load(); got != 1 {
					t.Errorf("attempts after cancellation = %d, want 1", got)
				}
			})
		})
	}
}

type rollbackTrackingTx struct {
	acquisitionTx
	rolledBack chan struct{}
}

func (tx rollbackTrackingTx) Rollback() error {
	close(tx.rolledBack)
	return nil
}

func TestNewTransactionRejectsLateBeginAfterCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		started := make(chan struct{})
		release := make(chan struct{})
		rolledBack := make(chan struct{})
		sess := newAcquisitionSession(t, func(context.Context, driver.TxOptions) (driver.Tx, error) {
			close(started)
			<-release
			return rollbackTrackingTx{rolledBack: rolledBack}, nil
		})

		type result struct {
			tx  Session
			err error
		}
		done := make(chan result, 1)
		go func() {
			tx, err := sess.NewTransaction(ctx, nil)
			done <- result{tx, err}
		}()

		<-started
		cancel()
		close(release)

		got := <-done
		if got.tx != nil {
			defer got.tx.Close()
			defer got.tx.Rollback()
			t.Error("NewTransaction returned a transaction after cancellation")
		}
		if !errors.Is(got.err, context.Canceled) {
			t.Errorf("begin error = %v, want context.Canceled", got.err)
		}
		synctest.Wait()

		select {
		case <-rolledBack:
		default:
			t.Error("late transaction was not rolled back")
		}
	})
}

func TestNewTransactionContextControlsLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		rolledBack := make(chan struct{})
		sess := newAcquisitionSession(t, func(context.Context, driver.TxOptions) (driver.Tx, error) {
			return rollbackTrackingTx{rolledBack: rolledBack}, nil
		})
		tx, err := sess.NewTransaction(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Close()
		defer tx.Rollback()

		cancel()
		synctest.Wait()
		select {
		case <-rolledBack:
		default:
			t.Fatal("database/sql did not roll back the transaction after cancellation")
		}
		if err := tx.Commit(); !errors.Is(err, sql.ErrTxDone) {
			t.Errorf("commit after rollback = %v, want sql.ErrTxDone", err)
		}
	})
}

func TestTxContextReportsContextEndingBeforeCommit(t *testing.T) {
	callbackErr := errors.New("test callback failed")
	for _, tc := range []struct {
		name        string
		deadline    bool
		callbackErr error
		wantErr     error
	}{
		{name: "cancel", wantErr: context.Canceled},
		{name: "deadline", deadline: true, wantErr: context.DeadlineExceeded},
		{name: "callback context error", callbackErr: context.Canceled, wantErr: context.Canceled},
		{name: "callback domain error", callbackErr: callbackErr, wantErr: callbackErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var ctx context.Context
				var cancel context.CancelFunc
				if tc.deadline {
					ctx, cancel = context.WithTimeout(context.Background(), time.Second)
				} else {
					ctx, cancel = context.WithCancel(context.Background())
				}
				defer cancel()

				rolledBack := make(chan struct{})
				sess := newAcquisitionSession(t, func(context.Context, driver.TxOptions) (driver.Tx, error) {
					return rollbackTrackingTx{rolledBack: rolledBack}, nil
				})
				err := sess.TxContext(ctx, func(db.Session) error {
					if tc.deadline {
						<-ctx.Done()
					} else {
						cancel()
					}
					synctest.Wait()
					select {
					case <-rolledBack:
					default:
						t.Error("database/sql did not roll back before callback returned")
					}
					return tc.callbackErr
				}, nil)
				if !errors.Is(err, tc.wantErr) {
					t.Errorf("transaction error = %v, want %v", err, tc.wantErr)
				}
				if tc.callbackErr != nil && err != tc.callbackErr {
					t.Errorf("transaction error = %v, want original callback error %v", err, tc.callbackErr)
				}
			})
		})
	}
}

func TestTransactionEntryPointsUseEffectiveContext(t *testing.T) {
	sessionCtx := context.WithValue(context.Background(), transactionContextKey{}, "session")
	explicitCtx := context.WithValue(context.Background(), transactionContextKey{}, "explicit")
	beginErr := errors.New("test begin stopped")
	run := func(db.Session) error { return nil }
	for _, tc := range []struct {
		name    string
		wantCtx context.Context
		wantErr error
		invoke  func(db.Session) error
	}{
		{name: "Tx", wantCtx: sessionCtx, invoke: func(s db.Session) error { return s.Tx(run) }},
		{name: "TxContext", wantCtx: explicitCtx, invoke: func(s db.Session) error { return s.TxContext(explicitCtx, run, nil) }},
		{name: "nil TxContext", wantCtx: context.Background(), invoke: func(s db.Session) error { return s.TxContext(nil, run, nil) }},
		{name: "nil NewTransaction", wantCtx: context.Background(), invoke: func(s db.Session) error { return beginWithContext(s.(Session), nil) }},
		{name: "InsertReturning", wantCtx: sessionCtx, wantErr: beginErr, invoke: func(s db.Session) error {
			return s.Collection("items").InsertReturning(&struct{ ID int }{})
		}},
		{name: "UpdateReturning", wantCtx: sessionCtx, wantErr: beginErr, invoke: func(s db.Session) error {
			return s.Collection("items").UpdateReturning(&struct {
				ID int `db:"id"`
			}{ID: 1})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var called bool
			sess := newAcquisitionSession(t, func(ctx context.Context, _ driver.TxOptions) (driver.Tx, error) {
				called = true
				if ctx != tc.wantCtx {
					t.Errorf("driver context = %v, want %v", ctx, tc.wantCtx)
				}
				if tc.wantErr != nil {
					return nil, tc.wantErr
				}
				return acquisitionTx{}, nil
			})
			sess.(*sessionWithContext).adapter = transactionContextAdapter{}

			if err := tc.invoke(sess.WithContext(sessionCtx)); err != tc.wantErr {
				t.Errorf("entry point returned %v, want %v", err, tc.wantErr)
			}
			if !called {
				t.Error("entry point did not reach driver BeginTx")
			}
		})
	}
}

func TestUpdateReturningKeepsItemUnchangedWhenBeginFails(t *testing.T) {
	beginErr := errors.New("test begin stopped")
	sess := newAcquisitionSession(t, func(context.Context, driver.TxOptions) (driver.Tx, error) {
		return nil, beginErr
	})
	sess.(*sessionWithContext).adapter = transactionContextAdapter{}
	item := struct {
		ID *int `db:"id"`
	}{}

	err := sess.Collection("items").UpdateReturning(&item)
	if err != beginErr {
		t.Fatalf("UpdateReturning error = %v, want %v", err, beginErr)
	}
	if item.ID != nil {
		t.Fatal("UpdateReturning initialized the key on a failed transaction")
	}
}

func beginWithContext(sess Session, ctx context.Context) error {
	tx, err := sess.NewTransaction(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Close()
	return tx.Rollback()
}
