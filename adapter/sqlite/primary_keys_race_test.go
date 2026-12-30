package sqlite_test

import (
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/upper/db/v4/adapter/sqlite"
)

// Concurrent primary-key lookups on one collection must not race: the
// collection keeps no lookup state of its own and delegates to the session's
// synchronized cache (public issue 594). Run with -race.
func TestConcurrentPrimaryKeysOnOneCollection(t *testing.T) {
	sess, err := sqlite.Open(sqlite.ConnectionURL{Database: filepath.Join(t.TempDir(), "pk.db")})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sess.Close()) })

	_, err = sess.SQL().Exec("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
	require.NoError(t, err)
	_, err = sess.SQL().Exec("INSERT INTO items (id, name) VALUES (1, 'one')")
	require.NoError(t, err)

	items := sess.Collection("items")
	keyed, ok := items.(interface{ PrimaryKeys() ([]string, error) })
	require.True(t, ok, "SQL collections expose PrimaryKeys")

	start := make(chan struct{})
	var workers sync.WaitGroup
	for i := range 32 {
		workers.Go(func() {
			<-start
			if i%2 == 0 {
				keys, err := keyed.PrimaryKeys()
				if err != nil {
					t.Errorf("PrimaryKeys: %v", err)
					return
				}
				if len(keys) != 1 || keys[0] != "id" {
					t.Errorf("PrimaryKeys = %v, want [id]", keys)
				}
				return
			}
			// A bare value condition is resolved through PrimaryKeys too.
			var row struct {
				Name string `db:"name"`
			}
			if err := items.Find(1).One(&row); err != nil {
				t.Errorf("Find(1): %v", err)
				return
			}
			if row.Name != "one" {
				t.Errorf("Find(1).name = %q, want one", row.Name)
			}
		})
	}
	close(start)
	workers.Wait()
}
