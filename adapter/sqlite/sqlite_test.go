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
