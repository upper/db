//go:build integration

package mssql_test

import (
	"net"
	"testing"

	"github.com/stretchr/testify/suite"
	"github.com/upper/db/v4/adapter/mssql"
	"github.com/upper/db/v4/internal/testsuite"
)

func TestIntegration(t *testing.T) {
	testsuite.RunIntegration(t, "mssql", func(c testsuite.Connection) (testsuite.Helper, suite.TestingSuite) {
		h := NewHelper(mssql.ConnectionURL{Database: "master", User: "sa", Password: c.Password, Host: net.JoinHostPort(c.Host, c.Port)})
		return h, nil
	})
}
