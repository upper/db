package sqlite_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	db "github.com/upper/db/v4"
	"github.com/upper/db/v4/adapter/sqlite"
)

func openRegressionDB(t *testing.T) db.Session {
	t.Helper()
	s, err := sqlite.Open(sqlite.ConnectionURL{Database: filepath.Join(t.TempDir(), "test.db")})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	previous := s.PreparedStatementCacheEnabled()
	t.Cleanup(func() { s.SetPreparedStatementCache(previous) })
	_, err = s.SQL().Exec("CREATE TABLE items (id INTEGER PRIMARY KEY)")
	require.NoError(t, err)
	_, err = s.SQL().Exec("INSERT INTO items VALUES (1), (2), (3)")
	require.NoError(t, err)
	return s
}

func TestOuterRollback(t *testing.T) {
	s := openRegressionDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stop := errors.New("force outer rollback")
	err := s.TxContext(ctx, func(tx db.Session) error {
		unexpected := func(db.Session) error {
			t.Error("nested transaction invoked its callback")
			return nil
		}
		require.ErrorIs(t, tx.Tx(unexpected), db.ErrAlreadyWithinTransaction)
		require.ErrorIs(t, tx.TxContext(ctx, unexpected, nil), db.ErrAlreadyWithinTransaction)
		_, err := tx.SQL().Exec("INSERT INTO items VALUES (4)")
		require.NoError(t, err)
		return stop
	}, nil)
	require.ErrorIs(t, err, stop)
	row, err := s.SQL().QueryRow("SELECT COUNT(*) FROM items WHERE id = 4")
	require.NoError(t, err)
	var count int
	require.NoError(t, row.Scan(&count))
	require.Zero(t, count)
}

func TestPreparedQueryReuse(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		name := "cache_off"
		if enabled {
			name = "cache_on"
		}

		t.Run(name+"/amendment", func(t *testing.T) {
			s := openRegressionDB(t)
			s.SetPreparedStatementCache(enabled)
			base := s.SQL().SelectFrom("items").Columns("id")

			for _, order := range []string{"ASC", "DESC"} {
				orderedQuery := base.Amend(func(sql string) string {
					return sql + " ORDER BY id " + order
				})

				var rows []struct {
					ID int `db:"id"`
				}
				require.NoError(t, orderedQuery.All(&rows))

				var ids []int
				for _, row := range rows {
					ids = append(ids, row.ID)
				}

				want := []int{1, 2, 3}
				if order == "DESC" {
					want = []int{3, 2, 1}
				}
				require.Equal(t, want, ids, order)
			}
		})

		t.Run(name+"/list_length", func(t *testing.T) {
			s := openRegressionDB(t)
			s.SetPreparedStatementCache(enabled)

			for _, ids := range [][]int{
				{1},
				{1, 2},
			} {
				row, err := s.SQL().QueryRow("SELECT COUNT(*) FROM items WHERE id IN ?", ids)
				require.NoError(t, err)

				var count int
				require.NoError(t, row.Scan(&count))

				require.Equal(t, len(ids), count)
			}
		})
	}
}
