//go:build integration

package mysql_test

import (
	"net"
	"testing"

	"github.com/stretchr/testify/suite"
	"github.com/upper/db/v4/adapter/mysql"
	"github.com/upper/db/v4/internal/testsuite"
)

func TestIntegration(t *testing.T) {
	testsuite.RunIntegration(t, "mysql", func(c testsuite.Connection) (testsuite.Helper, suite.TestingSuite) {
		h := NewHelper(mysql.ConnectionURL{Database: c.Database, User: c.User, Password: c.Password, Host: net.JoinHostPort(c.Host, c.Port), Options: map[string]string{"parseTime": "true", "time_zone": "'" + testsuite.TimeZone + "'", "loc": testsuite.TimeZone}})
		return h, &AdapterTests{Helper: h, Suite: testsuite.Suite{Helper: h}}
	})
}
