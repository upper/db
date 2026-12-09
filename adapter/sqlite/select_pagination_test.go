package sqlite_test

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	db "github.com/upper/db/v4"
	"github.com/upper/db/v4/adapter/sqlite"
)

func openSelectorTestDB(t *testing.T) db.Session {
	t.Helper()
	sess, err := sqlite.Open(sqlite.ConnectionURL{Database: filepath.Join(t.TempDir(), "selector.db")})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sess.Close()) })

	_, err = sess.SQL().Exec("CREATE TABLE items (id INTEGER PRIMARY KEY, a TEXT)")
	require.NoError(t, err)
	_, err = sess.SQL().Exec("INSERT INTO items VALUES (1, 'A'), (2, 'A'), (3, 'A'), (4, 'D')")
	require.NoError(t, err)
	return sess
}

func TestSelectorOrderByReplacesArguments(t *testing.T) {
	sess := openSelectorTestDB(t)
	original := sess.SQL().Select("a").From("items").
		Where("id > ?", 0).
		OrderBy(db.Func("ABS", -1), db.Raw("a = ?", "A"))

	replaced := original.OrderBy(db.Raw("a = ? DESC", "D"))
	require.Equal(t, `SELECT "a" FROM "items" WHERE (id > $1) ORDER BY a = $2 DESC`, replaced.String())
	require.Equal(t, []interface{}{0, "D"}, replaced.Arguments())
	require.Equal(t, []interface{}{0, -1, "A"}, original.Arguments())

	row, err := replaced.QueryRow()
	require.NoError(t, err)
	var first string
	require.NoError(t, row.Scan(&first))
	require.Equal(t, "D", first)

	unparameterized := replaced.OrderBy("a")
	require.Equal(t, `SELECT "a" FROM "items" WHERE (id > $1) ORDER BY "a" ASC`, unparameterized.String())
	require.Equal(t, []interface{}{0}, unparameterized.Arguments())

	row, err = unparameterized.QueryRow()
	require.NoError(t, err)
	require.NoError(t, row.Scan(&first))
	require.Equal(t, "A", first)
}

func TestPaginatorIteratorReturnsBuildError(t *testing.T) {
	sess := openSelectorTestDB(t)
	pag := sess.SQL().Select("id").From("items").Paginate(1)

	for _, tt := range []struct {
		name     string
		iterator func(db.Paginator) db.Iterator
	}{
		{"Iterator", func(p db.Paginator) db.Iterator { return p.Iterator() }},
		{"IteratorContext", func(p db.Paginator) db.Iterator { return p.IteratorContext(t.Context()) }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			invalid := pag.PrevPage(3)
			_, wantErr := invalid.Query()
			require.EqualError(t, wantErr, "Missing cursor column")
			iter := tt.iterator(invalid)
			var id int
			require.ErrorIs(t, iter.Err(), wantErr)
			require.ErrorIs(t, iter.NextScan(&id), wantErr)
			require.NoError(t, iter.Close())

			iter = tt.iterator(pag.Cursor("id").NextPage(2))
			t.Cleanup(func() { require.NoError(t, iter.Close()) })
			require.NoError(t, iter.NextScan(&id))
			require.Equal(t, 3, id)
			require.ErrorIs(t, iter.NextScan(&id), db.ErrNoMoreRows)
		})
	}
}
