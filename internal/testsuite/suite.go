// Package testsuite provides the shared adapter contracts. Only tests import it.
package testsuite

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	db "github.com/upper/db/v4"
)

const TimeZone = "America/Toronto"

var defaultTimeLocation = func() *time.Location {
	loc, err := time.LoadLocation(TimeZone)
	if err != nil {
		panic(err)
	}
	return loc
}()

type Helper interface {
	Session() db.Session
	Adapter() string
	SetUp() error
	TearDown() error
}

// Suite resets the fixture before each test and closes it even after Fatal/Skip.
// Testify suites must run serially: each has one current testing.T and session.
type Suite struct {
	suite.Suite
	Helper
}

func (s *Suite) BeforeTest(_, _ string) {
	t := s.T()
	require.NotNil(t, s.Helper)

	// Register before setup so partially opened sessions are also closed on failure.
	t.Cleanup(func() {
		if s.Helper.Session() != nil {
			require.NoError(t, s.Helper.TearDown())
		}
	})
	require.NoError(t, s.Helper.SetUp())
}

// Run runs the applicable common contracts, then any adapter-local regressions.
func Run(t *testing.T, helper Helper, extra suite.TestingSuite) {
	t.Helper()
	profile, ok := Profiles[helper.Adapter()]
	require.True(t, ok, "adapter must declare its shared contracts")
	require.NoError(t, validateSpecific(profile, extra), "adapter-specific regression registration")

	base := Suite{Helper: helper}

	t.Run("Generic", func(t *testing.T) {
		suite.Run(t, &GenericTestSuite{Suite: base})
	})

	t.Run("SQL", func(t *testing.T) {
		if profile.SQLExclusion != "" {
			t.Skip(profile.SQLExclusion)
		}
		suite.Run(t, &SQLTestSuite{Suite: base})
	})

	t.Run("Record", func(t *testing.T) {
		if profile.RecordExclusion != "" {
			t.Skip(profile.RecordExclusion)
		}
		suite.Run(t, &RecordTestSuite{Suite: base})
	})

	if extra != nil {
		t.Run("Specific", func(t *testing.T) {
			suite.Run(t, extra)
		})
	}
}

// validateSpecific catches a missing or partial registration before calling Testify.
func validateSpecific(profile Profile, extra suite.TestingSuite) error {
	count := 0
	if extra != nil {
		typ := reflect.TypeOf(extra)
		for i := 0; i < typ.NumMethod(); i++ {
			method := typ.Method(i)
			if strings.HasPrefix(method.Name, "Test") {
				if method.Type.NumIn() != 1 || method.Type.NumOut() != 0 {
					return fmt.Errorf("invalid suite method %s", method.Name)
				}
				count++
			}
		}
	}

	if count != profile.SpecificTests {
		return fmt.Errorf("registered %d adapter-specific cases; expected %d", count, profile.SpecificTests)
	}
	return nil
}
