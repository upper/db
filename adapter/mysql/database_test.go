package mysql

import (
	"database/sql/driver"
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
		require.Equal(t, `{"old":1}`, value)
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
		require.Equal(t, "null", value)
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

// In raw mode, byte slices hold BINARY, VARBINARY and BLOB data.
func TestConvertValueByteSliceRaw(t *testing.T) {
	d := &database{rawBytes: true}

	t.Run("argument", func(t *testing.T) {
		input := []byte{0x00, 0x01, 0xfe, 0xff}
		value, err := driver.DefaultParameterConverter.ConvertValue(d.ConvertValue(input))
		require.NoError(t, err)
		require.Equal(t, []byte{0x00, 0x01, 0xfe, 0xff}, value)
	})

	t.Run("scan", func(t *testing.T) {
		var target []byte
		require.Equal(t, &target, d.ConvertValue(&target))
	})

	t.Run("defined type keeps JSON", func(t *testing.T) {
		type legacyBytes []byte
		value, err := driver.DefaultParameterConverter.ConvertValue(d.ConvertValue(legacyBytes{0x00, 0x01, 0xfe, 0xff}))
		require.NoError(t, err)
		require.Equal(t, `"AAH+/w=="`, value)

		var target legacyBytes
		scanner, ok := d.ConvertValue(&target).(sqlbuilder.ScannerValuer)
		require.True(t, ok)
		require.NoError(t, scanner.Scan([]byte(`"AAH+/w=="`)))
		require.Equal(t, legacyBytes{0x00, 0x01, 0xfe, 0xff}, target)
	})
}

// In legacy mode, byte slices are encoded as quoted base64 JSON strings, as
// in earlier v4 releases.
func TestConvertValueByteSliceLegacy(t *testing.T) {
	d := &database{}

	t.Run("argument", func(t *testing.T) {
		value, err := driver.DefaultParameterConverter.ConvertValue(d.ConvertValue([]byte{0x00, 0x01, 0xfe, 0xff}))
		require.NoError(t, err)
		require.Equal(t, `"AAH+/w=="`, value)

		value, err = driver.DefaultParameterConverter.ConvertValue(d.ConvertValue([]byte(nil)))
		require.NoError(t, err)
		require.Equal(t, "null", value)
	})

	t.Run("scan", func(t *testing.T) {
		var target []byte
		scanner, ok := d.ConvertValue(&target).(sqlbuilder.ScannerValuer)
		require.True(t, ok)
		require.NoError(t, scanner.Scan([]byte(`"AAH+/w=="`)))
		require.Equal(t, []byte{0x00, 0x01, 0xfe, 0xff}, target)

		// BINARY(n) pads the stored text with zero bytes, which is not JSON.
		require.Error(t, scanner.Scan([]byte("\"AAH+/w==\"\x00\x00")))
	})
}
