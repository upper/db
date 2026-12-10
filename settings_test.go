package db

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type wrappedSettings struct{ Settings }

func TestSettingsSnapshot(t *testing.T) {
	original := DefaultSettings
	defaults := wrappedSettings{NewSettings()}
	DefaultSettings = defaults
	t.Cleanup(func() { DefaultSettings = original })
	defaults.SetPreparedStatementCache(true)
	defaults.SetConnMaxLifetime(time.Minute)
	defaults.SetConnMaxIdleTime(time.Second)
	defaults.SetMaxIdleConns(2)
	defaults.SetMaxOpenConns(8)
	defaults.SetMaxTransactionRetries(3)
	snapshot := NewSettings()
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			defaults.SetMaxIdleConns(4)
			defaults.SetPreparedStatementCache(false)
		}
	})
	for range 100 {
		_ = NewSettings()
	}
	wg.Wait()
	require.True(t, snapshot.PreparedStatementCacheEnabled())
	require.Equal(t, time.Minute, snapshot.ConnMaxLifetime())
	require.Equal(t, time.Second, snapshot.ConnMaxIdleTime())
	require.Equal(t, 2, snapshot.MaxIdleConns())
	require.Equal(t, 8, snapshot.MaxOpenConns())
	require.Equal(t, 3, snapshot.MaxTransactionRetries())
}
