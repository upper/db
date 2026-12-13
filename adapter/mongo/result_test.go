package mongo

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestDebugQueryFormatting(t *testing.T) {
	// The client needs no server connection to name a collection.
	client, err := mongo.Connect()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	collection := &Collection{collection: client.Database("test").Collection("items")}

	t.Run("formats clauses and JSON values in order", func(t *testing.T) {
		query := resultQuery{
			c:          collection,
			conditions: "active",
			limit:      5,
			offset:     2,
			fields:     []string{"name", "*", "ignored"},
			groupBy:    []interface{}{"category", 42, nil},
			sort:       []string{"name", "-rank", "with\"quote"},
		}
		want := `db.items.find.conds(active).limit(5).offset(2).select({"name":true})` +
			`.groupBy("category", 42, null).sort("name", "-rank", "with\"quote")`
		require.Equal(t, want, query.debugQuery("find"))
	})

	t.Run("omits projection if wildcard comes first", func(t *testing.T) {
		query := resultQuery{
			c:      collection,
			limit:  -1,
			offset: -2,
			fields: []string{"*", "ignored"},
		}
		require.Equal(t, "db.items.find", query.debugQuery("find"))
	})

	t.Run("panics on unsupported JSON grouping values", func(t *testing.T) {
		query := resultQuery{c: collection, groupBy: []interface{}{make(chan int)}}
		require.PanicsWithError(t, "json: unsupported type: chan int", func() {
			query.debugQuery("find")
		})
	})
}
