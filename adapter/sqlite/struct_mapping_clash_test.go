package sqlite_test

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/upper/db/v4/adapter/sqlite"
)

type clashAuthor struct {
	ID int64 `db:"id"`
}

type clashBook struct {
	ID     int64 `db:"id"`
	Author clashAuthor
}

// Known limitation, pinned as current behaviour: the untagged Author field is
// flattened, so Book.ID and Author.ID both map to the id column. The nested
// field wins on the insert and on the read, and no error is reported.
func TestUntaggedNamedStructFieldNameClash(t *testing.T) {
	sess, err := sqlite.Open(sqlite.ConnectionURL{Database: filepath.Join(t.TempDir(), "clash.db")})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sess.Close()) })

	_, err = sess.SQL().Exec("CREATE TABLE books (id INTEGER PRIMARY KEY)")
	require.NoError(t, err)

	_, err = sess.Collection("books").Insert(clashBook{ID: 1, Author: clashAuthor{ID: 99}})
	require.NoError(t, err)

	row, err := sess.SQL().QueryRow("SELECT id FROM books")
	require.NoError(t, err)
	var storedID int64
	require.NoError(t, row.Scan(&storedID))
	require.Equal(t, int64(99), storedID)

	var book clashBook
	require.NoError(t, sess.Collection("books").Find().One(&book))
	require.Equal(t, clashBook{ID: 0, Author: clashAuthor{ID: 99}}, book)
}
