package db

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

type captureStatus struct {
	Logger
	print func(...interface{})
}

func (l captureStatus) Print(v ...interface{}) { l.print(v...) }

func TestWarningStatus(t *testing.T) {
	type key struct{}
	status := &QueryStatus{RawQuery: "UPDATE accounts SET name = ?", Args: []interface{}{"argument-marker"}, Context: context.WithValue(context.Background(), key{}, "context-marker"), Err: errors.New("driver diagnostic")}
	var out bytes.Buffer
	c := loggingCollector{level: defaultLogLevel, logger: log.New(&out, "", 0)}
	c.Warn(status)
	require.Contains(t, out.String(), status.RawQuery)
	require.Contains(t, out.String(), "driver diagnostic")
	require.NotContains(t, out.String(), "argument-marker")
	require.NotContains(t, out.String(), "context-marker")
	c.SetLogger(captureStatus{print: func(v ...interface{}) { c.SetLevel(LogLevelDebug); require.Same(t, status, v[0]) }})
	c.Warn(status)
}

func TestConcurrentCollectorConfiguration(t *testing.T) {
	logger := log.New(io.Discard, "", 0)
	c := loggingCollector{logger: logger}
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			c.SetLogger(logger)
			c.SetLevel(LogLevelDebug)
		}
	})
	for range 100 {
		c.Warn("warning")
		c.Warnf("%s", "warning")
		_ = c.Level()
		_ = c.Logger()
	}
	wg.Wait()
}
