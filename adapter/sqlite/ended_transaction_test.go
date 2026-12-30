package sqlite_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	db "github.com/upper/db/v4"
)

// A transaction session kept past the end of its callback must return an
// error instead of using a released handle.
func TestEndedTransactionSessionReturnsError(t *testing.T) {
	stop := errors.New("force rollback")

	for _, ending := range []struct {
		name string
		err  error
	}{
		{"commit", nil},
		{"rollback", stop},
	} {
		for _, cache := range []bool{false, true} {
			name := ending.name + "/cache_off"
			if cache {
				name = ending.name + "/cache_on"
			}

			t.Run(name, func(t *testing.T) {
				s := openRegressionDB(t)
				s.SetPreparedStatementCache(cache)

				var kept db.Session
				err := s.Tx(func(tx db.Session) error {
					kept = tx
					return ending.err
				})
				require.ErrorIs(t, err, ending.err)
				require.NotNil(t, kept)

				_, err = kept.SQL().Exec("UPDATE items SET id = id + 10")
				require.ErrorIs(t, err, db.ErrNotConnected, "Exec")

				_, err = kept.SQL().Query("SELECT id FROM items")
				require.ErrorIs(t, err, db.ErrNotConnected, "Query")

				_, err = kept.SQL().QueryRow("SELECT id FROM items")
				require.ErrorIs(t, err, db.ErrNotConnected, "QueryRow")

				_, err = kept.SQL().Prepare("SELECT id FROM items")
				require.ErrorIs(t, err, db.ErrNotConnected, "Prepare")

				var rows []struct {
					ID int `db:"id"`
				}
				require.ErrorIs(t, kept.Collection("items").Find().All(&rows), db.ErrNotConnected, "Find")

				_, err = kept.Collection("items").Insert(map[string]int{"id": 9})
				require.ErrorIs(t, err, db.ErrNotConnected, "Insert")

				row, err := s.SQL().QueryRow("SELECT COUNT(*) FROM items WHERE id > 3")
				require.NoError(t, err)
				var count int
				require.NoError(t, row.Scan(&count))
				require.Zero(t, count)
			})
		}
	}
}
