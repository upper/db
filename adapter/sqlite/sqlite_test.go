package sqlite

import (
	"path/filepath"

	"database/sql"

	"github.com/upper/db/v4/internal/testsuite"
)

type AdapterTests struct {
	testsuite.Suite
}

func (s *AdapterTests) Test_Issue633_OpenSession() {
	sess, err := Open(s.Helper.(*Helper).connURL)
	s.Require().NoError(err)
	defer sess.Close()

	absoluteName, _ := filepath.Abs(s.Helper.(*Helper).connURL.Database)
	s.Equal(absoluteName, sess.Name())
	s.testScanDestinationValidation()
}

func (s *AdapterTests) Test_Issue633_NewAdapterWithFile() {
	sqldb, err := sql.Open("sqlite3", s.Helper.(*Helper).connURL.Database)
	s.Require().NoError(err)

	sess, err := New(sqldb)
	s.Require().NoError(err)
	defer sess.Close()

	absoluteName, _ := filepath.Abs(s.Helper.(*Helper).connURL.Database)
	s.Equal(absoluteName, sess.Name())
}

func (s *AdapterTests) Test_Issue633_NewAdapterWithMemory() {
	sqldb, err := sql.Open("sqlite3", ":memory:")
	s.Require().NoError(err)

	sess, err := New(sqldb)
	s.Require().NoError(err)
	defer sess.Close()

	s.Equal("main", sess.Name())
}

func (s *AdapterTests) testScanDestinationValidation() {
	type artist struct {
		ID int `db:"id"`
	}
	_, err := s.Helper.Session().Collection("artist").Insert(map[string]interface{}{"name": "test"})
	s.NoError(err)

	for _, test := range []struct {
		name string
		dst  interface{}
		want string
	}{
		{"One nil", nil, "argument must be an address"},
		{"One value", artist{}, "argument must be an address"},
		{"One typed nil", (*artist)(nil), "argument must be an address"},
	} {
		s.Run(test.name, func() {
			err := s.Helper.Session().Collection("artist").Find().One(test.dst)
			s.Require().EqualError(err, test.want)
		})
	}

	var one artist
	s.NoError(s.Helper.Session().Collection("artist").Find().One(&one))

	var nilArtists *[]artist
	s.Require().EqualError(s.Helper.Session().Collection("artist").Find().All(nil), "argument must be an address")
	s.Require().EqualError(s.Helper.Session().Collection("artist").Find().All([]artist{}), "argument must be an address")
	s.Require().EqualError(s.Helper.Session().Collection("artist").Find().All(nilArtists), "argument must be an address")
	s.Require().EqualError(s.Helper.Session().Collection("artist").Find().All(new(artist)), "argument must be a slice address")

	var artists []artist
	s.NoError(s.Helper.Session().Collection("artist").Find().All(&artists))
}
