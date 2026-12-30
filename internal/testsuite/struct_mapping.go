package testsuite

import (
	db "github.com/upper/db/v4"
)

// These SQL contracts pin how an untagged named struct field maps to columns.
// Each runs on every SQL adapter.

type artistProfile struct {
	Name string `db:"name"`
}

// A named struct field without a db tag is flattened like `db:",inline"`:
// its tagged fields are columns of the outer table on inserts, updates and
// reads, so a record round-trips through it.
func (s *SQLTestSuite) TestUntaggedNamedStructFieldRoundTrip() {
	type artistRecord struct {
		ID      int64 `db:"id,omitempty"`
		Profile artistProfile
	}
	type artistUpdate struct {
		Profile artistProfile
	}

	sess := s.Session()
	artist := sess.Collection("artist")
	s.Require().NoError(artist.Truncate())

	_, err := artist.Insert(artistRecord{Profile: artistProfile{Name: "Flattened insert"}})
	s.Require().NoError(err)

	var inserted artistRecord
	s.Require().NoError(artist.Find(db.Cond{"name": "Flattened insert"}).One(&inserted))
	s.Equal("Flattened insert", inserted.Profile.Name)

	err = artist.Find(db.Cond{"name": "Flattened insert"}).
		Update(artistUpdate{Profile: artistProfile{Name: "Flattened update"}})
	s.Require().NoError(err)

	var updated artistRecord
	s.Require().NoError(artist.Find(db.Cond{"name": "Flattened update"}).One(&updated))
	s.Equal("Flattened update", updated.Profile.Name)

	_, err = sess.SQL().InsertInto("artist").
		Values(artistRecord{Profile: artistProfile{Name: "Flattened builder"}}).
		Exec()
	s.Require().NoError(err)

	var built artistRecord
	s.Require().NoError(sess.SQL().SelectFrom("artist").Where("name", "Flattened builder").One(&built))
	s.Equal("Flattened builder", built.Profile.Name)
}

// `db:"-"` on the nested field excludes it on writes and on reads.
func (s *SQLTestSuite) TestUntaggedNamedStructFieldExcludedWithDash() {
	type artistRecord struct {
		ID      int64         `db:"id,omitempty"`
		Name    string        `db:"name"`
		Profile artistProfile `db:"-"`
	}

	sess := s.Session()
	artist := sess.Collection("artist")
	s.Require().NoError(artist.Truncate())

	_, err := artist.Insert(artistRecord{
		Name:    "Outer name",
		Profile: artistProfile{Name: "Excluded name"},
	})
	s.Require().NoError(err)

	count, err := artist.Find(db.Cond{"name": "Excluded name"}).Count()
	s.Require().NoError(err)
	s.Zero(count)

	var stored artistRecord
	s.Require().NoError(artist.Find(db.Cond{"name": "Outer name"}).One(&stored))
	s.Equal("Outer name", stored.Name)
	s.Zero(stored.Profile.Name)
}
