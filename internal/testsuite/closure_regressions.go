package testsuite

import (
	"bytes"
	"fmt"
	"runtime"
	"runtime/pprof"
	"time"

	db "github.com/upper/db/v4"
)

// These SQL contracts pin behaviour that public reports described as broken.
// Each runs on every SQL adapter so the finding holds for the whole matrix.

// Failing queries must release everything they start: 300 queries against a
// missing table may not leave goroutines behind (public issue 709).
func (s *SQLTestSuite) TestIssue709_FailingQueriesDoNotLeakGoroutines() {
	sess := s.Session()
	const missing = "issue_709_missing_table"

	// Every query below fails on purpose; keep their error logs out of CI.
	logLevel := db.LC().Level()
	db.LC().SetLevel(db.LogLevelFatal)
	defer db.LC().SetLevel(logLevel)

	type row struct {
		Name string `db:"name"`
	}
	fail := func(i int) {
		var rows []row
		switch i % 3 {
		case 0:
			s.Require().Error(sess.Collection(missing).Find().All(&rows))
		case 1:
			s.Require().Error(sess.SQL().SelectFrom(missing).All(&rows))
		default:
			res, err := sess.SQL().Query("SELECT name FROM " + missing)
			if err == nil {
				// Some drivers report the error only while reading the result.
				for res.Next() {
				}
				err = res.Err()
				s.Require().NoError(res.Close())
			}
			s.Require().Error(err)
		}
	}

	// Warm up the pool, prepared statement cache and driver goroutines first,
	// so the baseline counts only what the failing queries would add.
	for i := 0; i < 30; i++ {
		fail(i)
	}
	baseline := settledGoroutines(0, 2*time.Second)

	for i := 0; i < 300; i++ {
		fail(i)
	}

	// Drivers and the pool finish their bookkeeping asynchronously; allow a
	// small fixed margin, far below the one goroutine per query of a leak.
	const tolerance = 10
	after := settledGoroutines(baseline+tolerance, 15*time.Second)
	if after > baseline+tolerance {
		var dump bytes.Buffer
		_ = pprof.Lookup("goroutine").WriteTo(&dump, 1)
		s.Failf("goroutine leak",
			"goroutines grew from %d to %d after 300 failing queries (tolerance %d)\n%s",
			baseline, after, tolerance, dump.String())
	}
}

// settledGoroutines polls until the goroutine count is at most limit or stops
// changing, and returns the last count. A limit of 0 waits only for stability.
func settledGoroutines(limit int, timeout time.Duration) int {
	deadline := time.Now().Add(timeout)
	last, stable := runtime.NumGoroutine(), 0
	for time.Now().Before(deadline) {
		runtime.GC()
		time.Sleep(50 * time.Millisecond)
		n := runtime.NumGoroutine()
		if limit > 0 && n <= limit {
			return n
		}
		if n == last {
			stable++
			if limit == 0 && stable >= 5 {
				return n
			}
		} else {
			last, stable = n, 0
		}
	}
	return runtime.NumGoroutine()
}

// A builder query paginated over five rows reports five entries and three
// pages (public issue 607).
func (s *SQLTestSuite) TestIssue607_BuilderPaginatorTotals() {
	sess := s.Session()
	artist := sess.Collection("artist")
	s.Require().NoError(artist.Truncate())
	for i := 0; i < 5; i++ {
		_, err := artist.Insert(map[string]string{"name": fmt.Sprintf("issue-607-%d", i)})
		s.Require().NoError(err)
	}

	paginator := sess.SQL().Select("name").From("artist").Paginate(2)

	entries, err := paginator.TotalEntries()
	s.Require().NoError(err)
	s.Equal(uint64(5), entries)

	pages, err := paginator.TotalPages()
	s.Require().NoError(err)
	s.Equal(uint(3), pages)

	var last []artistType
	s.Require().NoError(paginator.Page(3).All(&last))
	s.Len(last, 1)

	// A filtered query, with a page fetched before the totals are read.
	_, err = artist.Insert(map[string]string{"name": "issue-607-unmatched"})
	s.Require().NoError(err)
	cond := db.Cond{"name": db.Like("issue-607-_")}
	if s.Adapter() == "ql" {
		cond = db.Cond{"name": db.Like("^issue-607-.$")}
	}
	filtered := sess.SQL().Select("name").From("artist").Where(cond).Paginate(2)

	var first []artistType
	s.Require().NoError(filtered.Page(1).All(&first))
	s.Len(first, 2)

	entries, err = filtered.TotalEntries()
	s.Require().NoError(err)
	s.Equal(uint64(5), entries)

	pages, err = filtered.TotalPages()
	s.Require().NoError(err)
	s.Equal(uint(3), pages)
}

// One() without a matching row returns db.ErrNoMoreRows from both the
// collection and the SQL builder (public issue 442).
func (s *SQLTestSuite) TestIssue442_OneWithoutMatchReturnsErrNoMoreRows() {
	sess := s.Session()
	noMatch := db.Cond{"name": "issue-442-no-such-artist"}

	var item artistType
	s.ErrorIs(sess.Collection("artist").Find(noMatch).One(&item), db.ErrNoMoreRows)
	s.ErrorIs(sess.SQL().SelectFrom("artist").Where(noMatch).One(&item), db.ErrNoMoreRows)
	s.ErrorIs(sess.SQL().Select("name").From("artist").Where("name = ?", "issue-442-no-such-artist").One(&item), db.ErrNoMoreRows)
	s.Zero(item)
}

// A slice bound to "IN ?" inside a joined subquery expands to one placeholder
// per element, and the arguments keep their order around it (public issue 671).
func (s *SQLTestSuite) TestIssue671_SliceArgumentInJoinedSubquery() {
	if s.Adapter() == "ql" {
		s.T().Skip("unsupported: QL has no inner JOIN")
	}
	sess := s.Session()

	var artists []artistType
	s.Require().NoError(sess.Collection("artist").Find().OrderBy("id").All(&artists))
	s.Require().Len(artists, 4)

	publication := sess.Collection("publication")
	for i, a := range artists {
		_, err := publication.Insert(map[string]interface{}{
			"title":     fmt.Sprintf("issue-671-%d", i),
			"author_id": a.ID,
		})
		s.Require().NoError(err)
	}
	titles := []string{"issue-671-0", "issue-671-2", "issue-671-3"}
	want := []string{artists[0].Name, artists[2].Name, artists[3].Name}

	type named struct {
		Name string `db:"name"`
	}
	names := func(q db.Selector) []string {
		var rows []named
		s.Require().NoError(q.All(&rows))
		out := make([]string, 0, len(rows))
		for _, r := range rows {
			out = append(out, r.Name)
		}
		return out
	}

	// The subquery as raw SQL.
	raw := sess.SQL().Select("a.name").From("artist AS a").
		Join(db.Raw("(SELECT author_id FROM publication WHERE title IN ?) AS p", titles)).
		On("p.author_id = a.id").
		Where("a.name <> ?", "issue-671-nobody").
		OrderBy("a.id")
	s.Equal([]interface{}{"issue-671-0", "issue-671-2", "issue-671-3", "issue-671-nobody"}, raw.Arguments())
	s.Equal(want, names(raw))

	// The subquery built with the SQL builder.
	sub := sess.SQL().Select("author_id").From("publication").Where("title IN ?", titles)
	built := sess.SQL().Select("a.name").From("artist AS a").
		Join(db.Raw("? AS p", sub)).
		On("p.author_id = a.id").
		Where("a.name <> ?", "issue-671-nobody").
		OrderBy("a.id")
	s.Equal(want, names(built))
}

// As() names a subquery in FROM; "table AS alias" in From() names a table.
// Both forms produce a usable alias (public issue 278).
func (s *SQLTestSuite) TestIssue278_SubqueryAndTableAliases() {
	sess := s.Session()

	// QL accepts the aliases but does not resolve alias-qualified columns.
	qualified := func(alias, column string) string {
		if s.Adapter() == "ql" {
			return column
		}
		return alias + "." + column
	}

	var viaSubquery []artistType
	q := sess.SQL().Select(qualified("sq", "name")).
		From(sess.SQL().Select("name").From("artist")).As("sq").
		Where(qualified("sq", "name")+" = ?", "Flea")
	s.Contains(q.String(), ") AS ")
	s.Require().NoError(q.All(&viaSubquery))
	s.Require().Len(viaSubquery, 1)
	s.Equal("Flea", viaSubquery[0].Name)

	var viaTable []artistType
	q = sess.SQL().Select(qualified("a", "name")).From("artist AS a").
		Where(qualified("a", "name")+" = ?", "Flea")
	s.Contains(q.String(), " AS ")
	s.Require().NoError(q.All(&viaTable))
	s.Require().Len(viaTable, 1)
	s.Equal("Flea", viaTable[0].Name)
}
