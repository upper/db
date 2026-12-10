package cockroachdb

import (
	"database/sql/driver"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/upper/db/v4/internal/sqlbuilder"
)

func TestConvertValueMapPointer(t *testing.T) {
	type counts map[string]int
	d := &database{}

	t.Run("argument", func(t *testing.T) {
		input := counts{"old": 1}
		converted := d.ConvertValue(&input)
		require.Equal(t, counts{"old": 1}, input)

		value, err := driver.DefaultParameterConverter.ConvertValue(converted)
		require.NoError(t, err)
		require.Equal(t, `{"old":1}`, fmt.Sprintf("%s", value))
		require.Equal(t, counts{"old": 1}, input)
	})

	t.Run("nil inputs", func(t *testing.T) {
		var pointer *counts
		value, err := driver.DefaultParameterConverter.ConvertValue(d.ConvertValue(pointer))
		require.NoError(t, err)
		require.Nil(t, value)

		var input counts
		value, err = driver.DefaultParameterConverter.ConvertValue(d.ConvertValue(&input))
		require.NoError(t, err)
		require.Equal(t, "null", fmt.Sprintf("%s", value))
		require.Nil(t, input)
	})

	t.Run("scan", func(t *testing.T) {
		original := counts{"old": 1}
		target := original
		scanner, ok := d.ConvertValue(&target).(sqlbuilder.ScannerValuer)
		require.True(t, ok)
		require.Equal(t, counts{"old": 1}, target)

		require.NoError(t, scanner.Scan([]byte(`{"new":2}`)))
		require.Equal(t, counts{"new": 2}, target)
		require.Equal(t, counts{"old": 1}, original)

		require.NoError(t, scanner.Scan(nil))
		require.Nil(t, target)
	})
}
