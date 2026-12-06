//go:build integration

package cockroachdb_test

import (
	"net"
	"testing"

	"github.com/stretchr/testify/suite"
	"github.com/upper/db/v4/adapter/cockroachdb"
	"github.com/upper/db/v4/internal/testsuite"
)

func TestIntegration(t *testing.T) {
	testsuite.RunIntegration(t, "cockroachdb", func(c testsuite.Connection) (testsuite.Helper, suite.TestingSuite) {
		h := NewHelper(cockroachdb.ConnectionURL{
			Database: c.Database,
			User:     c.User,
			Password: c.Password,
			Host:     net.JoinHostPort(c.Host, c.Port),
			Options: map[string]string{
				"timezone": testsuite.TimeZone,
				"sslmode":  "disable",
			},
		})
		return h, &AdapterTests{Helper: h, Suite: testsuite.Suite{Helper: h}}
	})
}
