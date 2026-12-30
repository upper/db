//go:build integration

package mssql_test

import (
	"context"
	"database/sql"
	"net"
	"testing"

	mssqldb "github.com/microsoft/go-mssqldb"
	"github.com/stretchr/testify/suite"
	db "github.com/upper/db/v4"
	"github.com/upper/db/v4/adapter/mssql"
	"github.com/upper/db/v4/internal/testsuite"
)

func TestIntegration(t *testing.T) {
	testsuite.RunIntegration(t, "mssql", func(c testsuite.Connection) (testsuite.Helper, suite.TestingSuite) {
		h := NewHelper(mssql.ConnectionURL{
			Database: "master",
			User:     "sa",
			Password: c.Password,
			Host:     net.JoinHostPort(c.Host, c.Port),
		})
		return h, &adapterTests{Suite: testsuite.Suite{Helper: h}}
	})
}

type adapterTests struct {
	testsuite.Suite
}

func (s *adapterTests) TestCachedSignedParameters() {
	sess := s.Session()
	sess.SetPreparedStatementCache(true)
	defer sess.SetPreparedStatementCache(false)

	var result int8
	for _, want := range []int8{-1, -128} {
		_, err := sess.SQL().Exec(
			"SET ? = ?",
			sql.Named("p1", sql.Out{Dest: &result}),
			want,
		)
		s.Require().NoError(err)
		s.Equal(want, result)
	}
}

func (s *adapterTests) TestPreparedSignedParameters() {
	s.checkPreparedSignedParameters(s.Session())

	err := s.Session().Tx(func(tx db.Session) error {
		s.checkPreparedSignedParameters(tx)
		return nil
	})
	s.Require().NoError(err)
}

func (s *adapterTests) checkPreparedSignedParameters(sess db.Session) {
	inputStmt, err := sess.SQL().Prepare("SELECT CAST(? AS BIGINT)")
	s.Require().NoError(err)
	defer inputStmt.Close()

	var actual int64
	s.Require().NoError(inputStmt.QueryRow(int8(-1)).Scan(&actual))
	s.Equal(int64(-1), actual)

	outputStmt, err := sess.SQL().Prepare("SET ? = -1")
	s.Require().NoError(err)
	defer outputStmt.Close()

	var result int8
	_, err = outputStmt.Exec(sql.Named("p1", sql.Out{Dest: &result}))
	s.Require().NoError(err)
	s.Equal(int8(-1), result)
}

func (s *adapterTests) TestRawConnectorAccess() {
	conn, err := s.Session().Driver().(*sql.DB).Conn(context.Background())
	s.Require().NoError(err)
	defer conn.Close()

	err = conn.Raw(func(driverConn any) error {
		unwrapper, ok := driverConn.(interface{ Unwrap() *mssqldb.Conn })
		s.Require().True(ok)
		s.Require().NotNil(unwrapper.Unwrap())
		return nil
	})
	s.Require().NoError(err)
}

func (s *adapterTests) TestCollectionExistsInDefaultSchema() {
	sess := s.Session()

	_, err := sess.SQL().Exec(`DROP TABLE IF EXISTS [table_exists_test]`)
	s.Require().NoError(err)
	_, err = sess.SQL().Exec(`CREATE TABLE [table_exists_test] (id INT PRIMARY KEY)`)
	s.Require().NoError(err)
	defer func() {
		_, err := sess.SQL().Exec(`DROP TABLE IF EXISTS [table_exists_test]`)
		s.Require().NoError(err)
	}()

	// The table is created in the default schema (dbo), not in a schema
	// named like the database.
	row, err := sess.SQL().QueryRow(`SELECT SCHEMA_NAME()`)
	s.Require().NoError(err)
	var schema string
	s.Require().NoError(row.Scan(&schema))
	s.Require().NotEqual(sess.Name(), schema)

	ok, err := sess.Collection("table_exists_test").Exists()
	s.Require().NoError(err)
	s.True(ok)

	ok, err = sess.Collection("table_exists_test_missing").Exists()
	s.ErrorIs(err, db.ErrCollectionDoesNotExist)
	s.False(ok)
}
