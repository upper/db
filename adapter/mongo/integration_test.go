//go:build integration

package mongo_test

import (
	"net"
	"testing"

	"github.com/stretchr/testify/suite"
	"github.com/upper/db/v4/adapter/mongo"
	"github.com/upper/db/v4/internal/testsuite"
)

func TestIntegration(t *testing.T) {
	testsuite.RunIntegration(t, "mongo", func(c testsuite.Connection) (testsuite.Helper, suite.TestingSuite) {
		h := NewHelper(mongo.ConnectionURL{
			Database: "admin",
			User:     c.User,
			Password: c.Password,
			Host:     net.JoinHostPort(c.Host, c.Port),
		})
		return h, &adapterSuite{Suite: testsuite.Suite{Helper: h}, connURL: h.connURL}
	})
}
