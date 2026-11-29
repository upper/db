package sqlite

import (
	"testing"

	"github.com/upper/db/v4/internal/testsuite"
)

func TestContracts(t *testing.T) {
	h := newHelper(t)
	testsuite.Run(t, h, &AdapterTests{Suite: testsuite.Suite{Helper: h}})
}
