package exql

import (
	"fmt"
	"sync"
	"testing"

	"github.com/upper/db/v4/internal/cache"
)

func TestConcurrentColdTemplateCompilation(t *testing.T) {
	layout := &Template{
		Cache:               cache.NewCache(),
		ColumnSeparator:     defaultColumnSeparator,
		IdentifierQuote:     defaultIdentifierQuote,
		IdentifierSeparator: defaultIdentifierSeparator,
		SelectLayout:        defaultSelectLayout,
		TableAliasLayout:    defaultTableAliasLayout,
	}

	start := make(chan struct{})
	var workers sync.WaitGroup
	for i := range 32 {
		name := fmt.Sprintf("table_%d", i)
		workers.Go(func() {
			<-start
			stmt := Statement{Type: Select, Table: TableWithName(name)}
			sql, err := stmt.Compile(layout)
			if err != nil {
				t.Errorf("compiling SELECT from %s: %v", name, err)
				return
			}

			got := reSpace.ReplaceAllString(sql, " ")
			want := fmt.Sprintf(`SELECT * FROM "%s"`, name)
			if got != want {
				t.Errorf("compiled SQL = %q, want %q", got, want)
			}
		})
	}
	close(start)
	workers.Wait()
}
