package testsuite

import db "github.com/upper/db/v4"

func (s *SQLTestSuite) TestGroupedPaginatorTotals() {
	sess := s.Session()
	stats := sess.Collection("stats_test")
	for i, group := range []int{1, 1, 1, 2} {
		_, err := stats.Insert(map[string]int{"numeric": group, "value": i + 1})
		s.Require().NoError(err)
	}

	base := sess.SQL().SelectFrom("stats_test").Where("value >=", 1)
	grouped := base.Columns("numeric", db.Raw("count(1) + ? AS counter", 1)).
		GroupBy("numeric").OrderBy("numeric").Limit(1).Offset(1)
	unnamed := base.Columns("numeric", db.Raw("count(1) + ?", 1)).GroupBy("numeric")
	duplicate := base.Columns("numeric", db.Raw("count(1) + ? AS counter", 1), db.Raw("count(1) + ? AS counter", 2)).
		GroupBy("numeric")

	for _, tt := range []struct {
		name    string
		page    db.Paginator
		entries uint64
		pages   uint
	}{
		{"grouped", grouped.Paginate(1), 2, 2},
		{"unnamed aggregate", unnamed.Paginate(1), 2, 2},
		{"duplicate projection names", duplicate.Paginate(1), 2, 2},
		{"empty", grouped.Where("value >", 4).Paginate(1), 0, 0},
		{"ungrouped", base.Columns(db.Raw("? AS counter", 1)).Paginate(3), 4, 2},
	} {
		s.Run(tt.name, func() {
			if s.Adapter() == "ql" && tt.name == "duplicate projection names" {
				s.T().Skip("QL requires unique field names in standalone SELECT")
			}
			entries, err := tt.page.TotalEntries()
			s.Require().NoError(err)
			s.Equal(tt.entries, entries)

			pages, err := tt.page.TotalPages()
			s.Require().NoError(err)
			s.Equal(tt.pages, pages)
		})
	}
}
