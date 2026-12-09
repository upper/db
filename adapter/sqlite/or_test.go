package sqlite_test

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	db "github.com/upper/db/v4"
	"github.com/upper/db/v4/adapter/sqlite"
)

func TestOrConditionGrouping(t *testing.T) {
	s, err := sqlite.Open(sqlite.ConnectionURL{Database: filepath.Join(t.TempDir(), "or.db")})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	_, err = s.SQL().Exec("CREATE TABLE items (id INTEGER PRIMARY KEY, color TEXT, size INTEGER)")
	require.NoError(t, err)
	_, err = s.SQL().Exec("INSERT INTO items VALUES (1,'red',2), (2,'red',3), (3,'blue',2), (4,'green',4)")
	require.NoError(t, err)

	redSize2 := db.Cond{"color": "red", "size": 2}
	green := db.Cond{"color": "green"}
	for name, filter := range map[string]*db.OrExpr{
		"one call": db.Or(redSize2, green),
		"in steps": db.Or().Or(redSize2).Or(green),
	} {
		t.Run(name, func(t *testing.T) {
			var rows []struct {
				ID int `db:"id"`
			}
			err := s.SQL().SelectFrom("items").Columns("id").Where(filter).OrderBy("id").All(&rows)
			require.NoError(t, err)
			var ids []int
			for _, row := range rows {
				ids = append(ids, row.ID)
			}
			require.Equal(t, []int{1, 4}, ids)
		})
	}
}
