package sqlbuilder

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/upper/db/v4"
)

func TestConcurrentSelectorReplay(t *testing.T) {
	b := &sqlBuilder{t: newTemplateWithUtils(&testTemplate)}
	base := b.SelectFrom("artist").Where(db.Cond{"id": 7}).Limit(-1).Offset(-1)
	page := base.Paginate(5).Page(0)
	for _, tc := range []struct {
		name  string
		query interface {
			String() string
			Arguments() []interface{}
		}
		suffix string
	}{
		{"base", base, ""},
		{"limited", base.Limit(2), " LIMIT 2"},
		{"first-page", page, " LIMIT 5"},
		{"next-page", page.Page(2), " LIMIT 5 OFFSET 5"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, `SELECT * FROM "artist" WHERE ("id" = $1)`+tc.suffix, tc.query.String())
			require.Equal(t, []interface{}{7}, tc.query.Arguments())
		})
	}
}
