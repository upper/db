//go:build !pq

package pgxcodec_test

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"
	"github.com/upper/db/v4/adapter/cockroachdb"
	"github.com/upper/db/v4/adapter/postgresql"
	"github.com/upper/db/v4/internal/pgxcodec"
)

type scannerValuer interface {
	sql.Scanner
	driver.Valuer
}

func TestAdapterArrays(t *testing.T) {
	tests := []struct {
		name        string
		postgresql  scannerValuer
		cockroachdb scannerValuer
		text        string
		invalid     string
	}{
		{
			"strings",
			&postgresql.StringArray{}, &cockroachdb.StringArray{},
			`{"",plain,"a,b","a\\b","a\"b","NULL"}`, "{NULL}",
		},
		{
			"bytea",
			&postgresql.ByteaArray{}, &cockroachdb.ByteaArray{},
			`{NULL,"\\x","\\x00ff"}`, `{"\\xzz"}`,
		},
		{
			"int64",
			&postgresql.Int64Array{}, &cockroachdb.Int64Array{},
			"{-2,9223372036854775807}", "{9223372036854775808}",
		},
		{
			"int32",
			&postgresql.Int32Array{}, &cockroachdb.Int32Array{},
			"{-2,2147483647}", "{2147483648}",
		},
		{
			"float64",
			&postgresql.Float64Array{}, &cockroachdb.Float64Array{},
			"{1.5,-2.25}", "{invalid}",
		},
		{
			"float32",
			&postgresql.Float32Array{}, &cockroachdb.Float32Array{},
			"{1.5,-2.25}", "{invalid}",
		},
		{
			"booleans",
			&postgresql.BoolArray{}, &cockroachdb.BoolArray{},
			"{t,f}", "{invalid}",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for _, array := range []scannerValuer{test.postgresql, test.cockroachdb} {
				require.NoError(t, array.Scan([]byte(test.text)), "%T", array)

				// Failed scans must preserve the last decoded value.
				require.Error(t, array.Scan(test.invalid), "%T", array)
				value, err := array.Value()
				require.NoError(t, err)
				require.Equal(t, test.text, value)

				require.NoError(t, array.Scan("{}"))
				value, err = array.Value()
				require.NoError(t, err)
				require.Equal(t, "{}", value)

				require.NoError(t, array.Scan(nil))
				value, err = array.Value()
				require.NoError(t, err)
				require.Nil(t, value)
			}
		})
	}
}

func TestArrayBounds(t *testing.T) {
	var values []int32
	for _, malformed := range []string{
		"{{1},{2}}",
		"[1:1]={1,2}",
		"[1:2147483647]={1}",
		"[3:1]={1}",
	} {
		err := pgxcodec.ScanArray(pgtype.Int4ArrayOID, &values, malformed)
		require.Error(t, err, malformed)
	}

	err := pgxcodec.ScanArray(pgtype.Int4ArrayOID, &values, "[0:1]={1,2}")
	require.NoError(t, err)
	require.Equal(t, []int32{1, 2}, values)
}

func TestAdapterBytea(t *testing.T) {
	for _, bytea := range []scannerValuer{new(postgresql.Bytea), new(cockroachdb.Bytea)} {
		require.NoError(t, bytea.Scan(`\x00ff`))
		require.Error(t, bytea.Scan(`\xzz`))
		value, err := bytea.Value()
		require.NoError(t, err)
		require.Equal(t, []byte{0, 255}, value)

		buffer := []byte{1, 2}
		require.NoError(t, bytea.Scan(buffer))
		buffer[0] = 0
		value, err = bytea.Value()
		require.NoError(t, err)
		require.Equal(t, []byte{1, 2}, value)

		require.NoError(t, bytea.Scan([]byte{}))
		value, err = bytea.Value()
		require.NoError(t, err)
		require.Equal(t, []byte{}, value)

		require.NoError(t, bytea.Scan(nil))
		value, err = bytea.Value()
		require.NoError(t, err)
		require.Nil(t, value)
	}
}

func TestAdapterJSONB(t *testing.T) {
	factories := []func(any) scannerValuer{
		func(data any) scannerValuer { return &postgresql.JSONB{Data: data} },
		func(data any) scannerValuer { return &cockroachdb.JSONB{Data: data} },
	}

	for _, newJSONB := range factories {
		const raw = `{ "key": true }`
		for _, input := range []any{raw, []byte(raw), json.RawMessage(raw), map[string]bool{"key": true}} {
			value, err := newJSONB(input).Value()
			require.NoError(t, err)
			require.JSONEq(t, raw, string(value.([]byte)))
		}

		value, err := newJSONB(raw).Value()
		require.NoError(t, err)
		require.Equal(t, []byte(raw), value)

		value, err = newJSONB(nil).Value()
		require.NoError(t, err)
		require.Nil(t, value)

		value, err = newJSONB("null").Value()
		require.NoError(t, err)
		require.Equal(t, []byte("null"), value)

		var dst []byte
		require.NoError(t, newJSONB(&dst).Scan(raw))
		require.Equal(t, []byte(raw), dst)
		require.NoError(t, newJSONB(&dst).Scan(nil))
		require.Nil(t, dst)

		object := map[string]bool{"stale": true}
		require.NoError(t, newJSONB(&object).Scan(raw))
		require.Equal(t, map[string]bool{"key": true}, object)

		require.Error(t, newJSONB(&object).Scan("invalid JSON"))
		require.Error(t, newJSONB(nil).Scan("invalid JSON"))
		require.Error(t, newJSONB(nil).Scan(42))

		wrapper := newJSONB(nil)
		require.NoError(t, json.Unmarshal([]byte(raw), wrapper))
		result, err := json.Marshal(wrapper)
		require.NoError(t, err)
		require.JSONEq(t, raw, string(result))
	}
}
