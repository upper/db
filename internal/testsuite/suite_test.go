package testsuite

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	db "github.com/upper/db/v4"
)

type lifecycleHelper struct{ setups, closes int }

func (h *lifecycleHelper) Adapter() string { return "probe" }
func (h *lifecycleHelper) SetUp() error    { h.setups++; return nil }
func (h *lifecycleHelper) TearDown() error { h.closes++; return nil }

// The probe only needs a non-nil session so the cleanup path runs.
func (h *lifecycleHelper) Session() db.Session { return &unusedSession{} }

type unusedSession struct{ db.Session }

type lifecycleProbe struct {
	Suite
	helper *lifecycleHelper
}

func (s *lifecycleProbe) TestFirst() { s.T().Skip("exercise cleanup after SkipNow") }
func (s *lifecycleProbe) TestSecond() {
	s.Equal(2, s.helper.setups)
	s.Equal(1, s.helper.closes, "previous test must be closed before the next setup")
}
func TestLifecycle(t *testing.T) {
	h := &lifecycleHelper{}
	suite.Run(t, &lifecycleProbe{Suite: Suite{Helper: h}, helper: h})
	require.Equal(t, 2, h.setups)
	require.Equal(t, 2, h.closes)
}

func TestTargetRegistry(t *testing.T) {
	seen := map[string]bool{}
	families := map[string]bool{}
	require.Len(t, Targets, 12, "retain the existing external version coverage")
	for _, target := range Targets {
		require.NotEmpty(t, target.Version)
		require.False(t, seen[target.Name], "duplicate target %s", target.Name)
		seen[target.Name] = true
		_, ok := Profiles[target.Adapter]
		require.True(t, ok, "target lacks a contract profile")
		families[target.Adapter] = true
	}
	require.Len(t, families, 5)
	require.Contains(t, Profiles, "sqlite")
	require.Contains(t, Profiles, "ql")
}

func TestSpecificRegistration(t *testing.T) {
	require.Error(t, validateSpecific(Profile{SpecificTests: 2}, nil), "cannot silently omit the suite")
	probe := &lifecycleProbe{}
	require.NoError(t, validateSpecific(Profile{SpecificTests: 2}, probe))
	require.Error(t, validateSpecific(Profile{SpecificTests: 3}, probe), "cannot silently drop a regression method")
}

func TestTargetSelection(t *testing.T) {
	all, err := targetsFor("postgresql", "")
	require.NoError(t, err)
	require.Len(t, all, 3)
	family, err := targetsFor("postgresql", "postgresql")
	require.NoError(t, err)
	require.Equal(t, all, family)
	one, err := targetsFor("postgresql", "postgresql-16")
	require.NoError(t, err)
	require.Equal(t, all[1:2], one)
	other, err := targetsFor("mysql", "postgresql-16")
	require.NoError(t, err)
	require.Empty(t, other, "focused run must not provision unrelated databases")
	_, err = targetsFor("postgresql", "postgresql-typo")
	require.Error(t, err, "a misspelled target must not silently pass with no tests")
	_, err = targetsFor("unknown", "")
	require.Error(t, err)
}
