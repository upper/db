package sqlite_test

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	db "github.com/upper/db/v4"
	"github.com/upper/db/v4/adapter/sqlite"
)

func TestInsertPositionalRowWidth(t *testing.T) {
	s, err := sqlite.Open(sqlite.ConnectionURL{Database: filepath.Join(t.TempDir(), "insert.db")})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	builder := s.SQL()
	_, err = builder.Exec("CREATE TABLE items (a TEXT, b TEXT)")
	require.NoError(t, err)

	insert := builder.InsertInto("items").Columns("a", "b")
	for _, test := range []struct {
		name   string
		values []interface{}
		err    string
	}{
		{"short row", []interface{}{"A2"}, "insert row 2: got 1 values for 2 columns"},
		{"long row", []interface{}{"A2", "B2", "C2"}, "insert row 2: got 3 values for 2 columns"},
		{"empty row", nil, "insert row 2: got 0 values for 2 columns"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := insert.Values("A1", "B1").Values(test.values...).Values("A3", "B3").Exec()
			require.EqualError(t, err, test.err)
			count, err := s.Collection("items").Find().Count()
			require.NoError(t, err)
			require.Zero(t, count)
		})
	}
	_, err = builder.InsertInto("items").Values("A1", "B1").Values("A2").Values("A3", "B3").Exec()
	require.EqualError(t, err, "insert row 2: got 1 values for 2 columns")
	count, err := s.Collection("items").Find().Count()
	require.NoError(t, err)
	require.Zero(t, count)

	_, err = insert.Values("A1", "B1").Values("A2", "B2").Values("A3", "B3").Exec()
	require.NoError(t, err)
	type row struct {
		A string `db:"a"`
		B string `db:"b"`
	}
	var got []row
	require.NoError(t, builder.SelectFrom("items").OrderBy("a").All(&got))
	require.Equal(t, []row{{"A1", "B1"}, {"A2", "B2"}, {"A3", "B3"}}, got)
}

func TestInsertMappedRowColumns(t *testing.T) {
	s, err := sqlite.Open(sqlite.ConnectionURL{Database: filepath.Join(t.TempDir(), "insert.db")})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	builder := s.SQL()
	_, err = builder.Exec("CREATE TABLE items (a TEXT, b TEXT, c TEXT)")
	require.NoError(t, err)

	type row struct {
		A string `db:"a"`
		B string `db:"b"`
	}
	insert := builder.InsertInto("items")
	first := map[string]string{"a": "A1", "b": "B1"}
	tests := []struct {
		name   string
		insert db.Inserter
		err    string
	}{
		{"different map key", insert.Values(first).Values(map[string]string{"a": "A2", "c": "C2"}), "insert row 2: mapped columns"},
		{"missing map key", insert.Values(first).Values(map[string]string{"a": "A2"}), "insert row 2: got 1 values for 2 columns"},
		{"extra map key", insert.Values(first).Values(map[string]string{"a": "A2", "b": "B2", "c": "C2"}), "insert row 2: got 3 values for 2 columns"},
		{"missing explicit column", insert.Columns("b", "c").Values(first), "insert row 1: mapped columns"},
		{"different struct field", insert.Values(row{"A1", "B1"}).Values(struct {
			A string `db:"a"`
			C string `db:"c"`
		}{"A2", "C2"}), "insert row 2: mapped columns"},
		{"omitted explicit column", insert.Columns("a", "b").Values(struct {
			A string `db:"a"`
			B string `db:"b,omitempty"`
		}{A: "A1"}), "insert row 1: got 1 values for 2 columns"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := test.insert.Exec()
			require.ErrorContains(t, err, test.err)
			count, err := s.Collection("items").Find().Count()
			require.NoError(t, err)
			require.Zero(t, count)
		})
	}

	_, err = insert.Values(first).Values(map[string]string{"b": "B2", "a": "A2"}).Exec()
	require.NoError(t, err)
	_, err = insert.Columns("b", "a").Values(map[string]string{"a": "A3", "b": "B3"}).Exec()
	require.NoError(t, err)
	_, err = insert.Columns("b", "a").Values(row{"A4", "B4"}).Values(map[string]string{"a": "A5", "b": "B5"}).Exec()
	require.NoError(t, err)
	var got []row
	require.NoError(t, builder.SelectFrom("items").Columns("a", "b").OrderBy("a").All(&got))
	require.Equal(t, []row{{"A1", "B1"}, {"A2", "B2"}, {"A3", "B3"}, {"A4", "B4"}, {"A5", "B5"}}, got)
}
