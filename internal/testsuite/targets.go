package testsuite

import "fmt"

// Exclusions explain either an unsupported contract or a known coverage gap.
// A coverage gap is not a declaration that the database lacks the capability.
type Profile struct {
	SpecificTests   int
	SQLExclusion    string
	RecordExclusion string
}

var Profiles = map[string]Profile{
	"postgresql": {SpecificTests: 17}, "cockroachdb": {SpecificTests: 13}, "mysql": {SpecificTests: 3}, "sqlite": {SpecificTests: 3},
	"ql":    {RecordExclusion: "known coverage gap: QL Record fixtures are not implemented"},
	"mssql": {SpecificTests: 3, RecordExclusion: "known coverage gap: MSSQL Record suite remains disabled"},
	"mongo": {SpecificTests: 3, SQLExclusion: "unsupported: MongoDB has no SQL builder", RecordExclusion: "known coverage gap: MongoDB Record suite remains disabled"},
}

// Targets is the sole database-version registry, consumed by the runner and Ansible.
// Slice order also makes test discovery and execution deterministic.
var Targets = []Target{
	{"postgresql-17", "postgresql", "17"},
	{"postgresql-16", "postgresql", "16"},
	{"postgresql-15", "postgresql", "15"},
	{"mysql-latest", "mysql", "latest"},
	{"mysql-lts", "mysql", "lts"},
	{"mysql-5", "mysql", "5"},
	{"cockroachdb-v23", "cockroachdb", "v23.2.6"},
	{"cockroachdb-v22", "cockroachdb", "v22.2.19"},
	{"mssql-2022", "mssql", "2022-latest"},
	{"mssql-2019", "mssql", "2019-latest"},
	{"mongodb-8", "mongo", "8"},
	{"mongodb-7", "mongo", "7"},
}

type Target struct{ Name, Adapter, Version string }

func targetsFor(adapter, selection string) ([]Target, error) {
	validSelection := selection == ""
	validAdapter := false
	var selected []Target
	for _, target := range Targets {
		validSelection = validSelection || selection == target.Adapter || selection == target.Name
		if target.Adapter != adapter {
			continue
		}
		validAdapter = true
		if selection == "" || selection == adapter || selection == target.Name {
			selected = append(selected, target)
		}
	}
	if !validAdapter {
		return nil, fmt.Errorf("unknown external adapter %q", adapter)
	}
	if !validSelection {
		return nil, fmt.Errorf("unknown TARGET %q", selection)
	}
	return selected, nil
}
