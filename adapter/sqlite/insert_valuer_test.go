package sqlite_test

import (
	"database/sql/driver"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	db "github.com/upper/db/v4"
	"github.com/upper/db/v4/adapter/sqlite"
)

var valuerCalls atomic.Int64

// valuerMeta is a struct column type that implements driver.Valuer and
// sql.Scanner. Its field has no db tag.
type valuerMeta struct{ V string }

func (m valuerMeta) Value() (driver.Value, error) {
	valuerCalls.Add(1)
	return "valuer:" + m.V, nil
}

func (m *valuerMeta) Scan(src interface{}) error {
	switch s := src.(type) {
	case string:
		m.V = s
	case []byte:
		m.V = string(s)
	default:
		return errors.New("valuerMeta: unexpected source type")
	}
	return nil
}

// marshalerMeta is a struct column type that implements db.Marshaler.
type marshalerMeta struct{ V string }

func (m marshalerMeta) MarshalDB() (interface{}, error) {
	return "marshaler:" + m.V, nil
}

type valuerCourse struct {
	ID   int64      `db:"id,omitempty"`
	Meta valuerMeta `db:"meta"`
}

type valuerPtrCourse struct {
	ID   int64       `db:"id,omitempty"`
	Meta *valuerMeta `db:"meta"`
}

type marshalerCourse struct {
	ID   int64         `db:"id,omitempty"`
	Meta marshalerMeta `db:"meta"`
}

// valuerRecord is a record whose type also implements driver.Valuer. Values
// must still map it by its tagged fields.
type valuerRecord struct {
	Name string `db:"name"`
	Rank int    `db:"rank,omitempty"`
}

func (r valuerRecord) Value() (driver.Value, error) {
	return r.Name, nil
}

type metaOnlyRecord struct {
	Meta string `db:"meta"`
}

// otherValuerRecord implements driver.Valuer and maps to a column that the
// courses table does not have.
type otherValuerRecord struct {
	Other string `db:"other"`
}

func (r otherValuerRecord) Value() (driver.Value, error) {
	return r.Other, nil
}

func openValuerTestDB(t *testing.T) db.Session {
	t.Helper()
	sess, err := sqlite.Open(sqlite.ConnectionURL{Database: filepath.Join(t.TempDir(), "valuer.db")})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sess.Close()) })

	_, err = sess.SQL().Exec("CREATE TABLE courses (id INTEGER PRIMARY KEY, meta TEXT)")
	require.NoError(t, err)
	return sess
}

func storedMeta(t *testing.T, sess db.Session, id int64) string {
	t.Helper()
	row, err := sess.SQL().QueryRow("SELECT meta FROM courses WHERE id = ?", id)
	require.NoError(t, err)
	var meta string
	require.NoError(t, row.Scan(&meta))
	return meta
}

func TestCollectionInsertValuerStructField(t *testing.T) {
	sess := openValuerTestDB(t)
	col := sess.Collection("courses")

	t.Run("Insert", func(t *testing.T) {
		before := valuerCalls.Load()
		res, err := col.Insert(valuerCourse{Meta: valuerMeta{V: "a"}})
		require.NoError(t, err)
		require.Greater(t, valuerCalls.Load(), before)
		id, ok := res.ID().(int64)
		require.True(t, ok)
		require.Equal(t, "valuer:a", storedMeta(t, sess, id))
	})

	t.Run("InsertPointerField", func(t *testing.T) {
		res, err := col.Insert(valuerPtrCourse{Meta: &valuerMeta{V: "b"}})
		require.NoError(t, err)
		id, ok := res.ID().(int64)
		require.True(t, ok)
		require.Equal(t, "valuer:b", storedMeta(t, sess, id))
	})

	t.Run("InsertMarshaler", func(t *testing.T) {
		res, err := col.Insert(marshalerCourse{Meta: marshalerMeta{V: "c"}})
		require.NoError(t, err)
		id, ok := res.ID().(int64)
		require.True(t, ok)
		require.Equal(t, "marshaler:c", storedMeta(t, sess, id))
	})

	t.Run("InsertReturning", func(t *testing.T) {
		c := valuerCourse{Meta: valuerMeta{V: "d"}}
		require.NoError(t, col.InsertReturning(&c))
		require.NotZero(t, c.ID)
		require.Equal(t, "valuer:d", c.Meta.V)
		require.Equal(t, "valuer:d", storedMeta(t, sess, c.ID))
	})

	t.Run("InsertReturningPointerField", func(t *testing.T) {
		c := valuerPtrCourse{Meta: &valuerMeta{V: "e"}}
		require.NoError(t, col.InsertReturning(&c))
		require.NotZero(t, c.ID)
		require.NotNil(t, c.Meta)
		require.Equal(t, "valuer:e", c.Meta.V)
	})

	t.Run("UpdateReturning", func(t *testing.T) {
		c := valuerCourse{Meta: valuerMeta{V: "f"}}
		require.NoError(t, col.InsertReturning(&c))
		c.Meta = valuerMeta{V: "g"}
		require.NoError(t, col.UpdateReturning(&c))
		require.Equal(t, "valuer:g", c.Meta.V)
		require.Equal(t, "valuer:g", storedMeta(t, sess, c.ID))
	})

	t.Run("ResultUpdate", func(t *testing.T) {
		c := valuerCourse{Meta: valuerMeta{V: "h"}}
		require.NoError(t, col.InsertReturning(&c))
		require.NoError(t, col.Find(c.ID).Update(valuerCourse{ID: c.ID, Meta: valuerMeta{V: "i"}}))
		require.Equal(t, "valuer:i", storedMeta(t, sess, c.ID))
	})

	t.Run("BuilderInsertValuerRecord", func(t *testing.T) {
		_, err := sess.SQL().Exec("CREATE TABLE ranked (name TEXT, rank INTEGER NOT NULL DEFAULT 0)")
		require.NoError(t, err)

		_, err = sess.SQL().InsertInto("ranked").Values(valuerRecord{Name: "x", Rank: 1}).Exec()
		require.NoError(t, err)
		_, err = sess.SQL().InsertInto("ranked").Columns("rank", "name").Values(valuerRecord{Name: "y", Rank: 2}).Exec()
		require.NoError(t, err)
		_, err = sess.SQL().InsertInto("ranked").Columns("name").Values(valuerRecord{Name: "z"}).Exec()
		require.NoError(t, err)

		var rows []valuerRecord
		require.NoError(t, sess.SQL().SelectFrom("ranked").OrderBy("name").All(&rows))
		require.Equal(t, []valuerRecord{{Name: "x", Rank: 1}, {Name: "y", Rank: 2}, {Name: "z"}}, rows)
	})

	t.Run("BuilderInsertMismatchedValuerRecords", func(t *testing.T) {
		var before uint64
		row, err := sess.SQL().QueryRow("SELECT COUNT(1) FROM courses")
		require.NoError(t, err)
		require.NoError(t, row.Scan(&before))

		_, err = sess.SQL().InsertInto("courses").
			Values(metaOnlyRecord{Meta: "k"}).
			Values(otherValuerRecord{Other: "l"}).
			Exec()
		require.EqualError(t, err, `insert row 2: mapped columns ["other"] do not match insert columns ["meta"]`)

		var after uint64
		row, err = sess.SQL().QueryRow("SELECT COUNT(1) FROM courses")
		require.NoError(t, err)
		require.NoError(t, row.Scan(&after))
		require.Equal(t, before, after)
	})
}
