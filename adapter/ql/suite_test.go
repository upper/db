package ql

import (
	"testing"

	"github.com/upper/db/v4/internal/testsuite"
)

func TestContracts(t *testing.T) {
	h := newHelper(t)
	testsuite.Run(t, h, nil)
}
