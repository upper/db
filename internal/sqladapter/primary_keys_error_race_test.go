package sqladapter

import (
	"context"
	"database/sql/driver"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

var errPrimaryKeyLookup = errors.New("test primary key lookup failed")

type failingPrimaryKeyAdapter struct {
	transactionContextAdapter
	calls *atomic.Int32
}

func (a failingPrimaryKeyAdapter) PrimaryKeys(Session, string) ([]string, error) {
	a.calls.Add(1)
	return nil, errPrimaryKeyLookup
}

// A failing primary-key lookup must not leave shared state behind: concurrent
// PrimaryKeys() and Find(id) calls on one collection each get the adapter's
// error, nothing is cached, and the race detector sees no write to shared
// collection state (public issue 594). Run with -race.
func TestConcurrentFailingPrimaryKeysOnOneCollection(t *testing.T) {
	sess := newAcquisitionSession(t, func(context.Context, driver.TxOptions) (driver.Tx, error) {
		return nil, errors.New("no transactions in this test")
	})
	var calls atomic.Int32
	sess.(*sessionWithContext).adapter = failingPrimaryKeyAdapter{calls: &calls}
	col := sess.Collection("items")
	keyed, ok := col.(interface{ PrimaryKeys() ([]string, error) })
	require.True(t, ok, "SQL collections expose PrimaryKeys")

	const workers = 32
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			<-start
			if i%2 == 0 {
				keys, err := keyed.PrimaryKeys()
				if !errors.Is(err, errPrimaryKeyLookup) || keys != nil {
					t.Errorf("PrimaryKeys() = %v, %v; want nil, %v", keys, err, errPrimaryKeyLookup)
				}
				return
			}
			var row map[string]interface{}
			if err := col.Find(1).One(&row); !errors.Is(err, errPrimaryKeyLookup) {
				t.Errorf("Find(1).One() error = %v; want %v", err, errPrimaryKeyLookup)
			}
		})
	}
	close(start)
	wg.Wait()

	require.Equal(t, int32(workers), calls.Load(), "a failed lookup must not be cached")
}
