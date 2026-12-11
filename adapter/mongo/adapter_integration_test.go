//go:build integration

package mongo_test

import (
	"context"
	"strings"

	"github.com/stretchr/testify/require"
	db "github.com/upper/db/v4"
	"github.com/upper/db/v4/adapter/mongo"
	"github.com/upper/db/v4/internal/testsuite"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
)

type adapterSuite struct {
	testsuite.Suite
	connURL mongo.ConnectionURL
}

func (s *adapterSuite) TestBSONObjectIDRoundTrip() {
	t := s.T()
	col := s.Session().Collection("bson_round_trip")
	t.Cleanup(func() { require.NoError(t, col.Truncate()) })

	nested := bson.D{
		{Key: "label", Value: "value"},
		{Key: "count", Value: int32(3)},
	}
	inserted, err := col.Insert(bson.M{"nested": nested})
	require.NoError(t, err)
	id, ok := inserted.ID().(bson.ObjectID)
	require.True(t, ok, "generated ID has type %T", inserted.ID())
	require.False(t, id.IsZero())

	query := col.Find(db.Cond{"_id": id})
	var doc bson.M
	require.NoError(t, query.One(&doc))
	require.Equal(t, id, doc["_id"])
	require.Equal(t, nested, doc["nested"])

	var record struct {
		ID     string `bson:"_id"`
		Nested struct {
			Label string `bson:"label"`
			Count int32  `bson:"count"`
		} `bson:"nested"`
	}
	require.NoError(t, query.One(&record))
	require.Equal(t, id.Hex(), record.ID)
	require.Equal(t, "value", record.Nested.Label)
	require.Equal(t, int32(3), record.Nested.Count)
}

func (s *adapterSuite) TestParsedURLAndClientLifecycle() {
	t := s.T()
	ctx := context.Background()
	connURL := s.connURL
	connURL.Database = "upper_db_mongo_lifecycle"
	connURL.Options = map[string]string{
		"authSource":               s.connURL.Database,
		"serverSelectionTimeoutMS": "5000",
	}

	parsed, err := mongo.ParseURL(connURL.String())
	require.NoError(t, err)
	require.Equal(t, connURL.Database, parsed.Database)
	require.Equal(t, connURL.Options, parsed.Options)

	session, err := db.Open(mongo.Adapter, parsed)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, session.Close()) })
	require.NoError(t, session.Ping())

	client, ok := session.Driver().(*mongodrv.Client)
	require.True(t, ok, "Driver has type %T", session.Driver())
	database := client.Database(parsed.Database)
	t.Cleanup(func() { require.NoError(t, database.Drop(ctx)) })

	const collection = "lifecycle"
	_, err = session.Collection(collection).Insert(bson.D{{Key: "_id", Value: "selected_database"}})
	require.NoError(t, err)
	require.NoError(t, database.Collection(collection).FindOne(ctx, bson.M{"_id": "selected_database"}).Err())

	// The authentication database should not receive the insert.
	err = client.Database(parsed.Options["authSource"]).Collection(collection).FindOne(ctx, bson.M{}).Err()
	require.ErrorIs(t, err, mongodrv.ErrNoDocuments)

	source := session.(*mongo.Source)
	clone, err := source.Clone()
	require.NoError(t, err)
	t.Cleanup(func() {
		if clone != nil {
			require.NoError(t, clone.Close())
		}
	})
	cloneClient, ok := clone.Driver().(*mongodrv.Client)
	require.True(t, ok, "cloned Driver has type %T", clone.Driver())
	require.NotSame(t, client, cloneClient)
	count, err := clone.Collection(collection).Count()
	require.NoError(t, err)
	require.EqualValues(t, 1, count)

	require.NoError(t, clone.Close())
	clone = nil
	require.ErrorIs(t, cloneClient.Ping(ctx, nil), mongodrv.ErrClientDisconnected)
	require.NoError(t, session.Ping())

	badURL := parsed
	badURL.Password = strings.Repeat("x", len(parsed.Password))
	failed, err := mongo.Open(badURL)
	require.Nil(t, failed)
	require.ErrorContains(t, err, "Ping:")
	require.ErrorContains(t, err, "AuthenticationFailed")

	badURL.Database = "failed_mongo_lifecycle"
	require.ErrorContains(t, source.Open(badURL), "AuthenticationFailed")
	require.Same(t, client, source.Driver())
	require.Equal(t, parsed.Database, source.ConnectionURL().(mongo.ConnectionURL).Database)
	require.NoError(t, source.Ping())
}

func (s *adapterSuite) TestUnacknowledgedWritesReturnErrors() {
	t := s.T()
	connURL := s.connURL
	connURL.Database = "upper_db_mongo_unacknowledged"
	connURL.Options = map[string]string{
		"authSource": s.connURL.Database,
		"w":          "0",
	}

	acknowledgedClient := s.Session().Driver().(*mongodrv.Client)
	t.Cleanup(func() {
		require.NoError(t, acknowledgedClient.Database(connURL.Database).Drop(context.Background()))
	})

	session, err := mongo.Open(connURL)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, session.Close()) })

	col := session.Collection("writes")
	filter := db.Cond{"_id": "unacknowledged"}
	inserted, err := col.Insert(bson.M{"_id": "unacknowledged"})
	require.ErrorIs(t, err, mongo.ErrUnacknowledgedWrite)
	require.Nil(t, inserted)
	require.ErrorIs(t, col.Find(filter).Update(bson.M{"value": 1}), mongo.ErrUnacknowledgedWrite)
	require.ErrorIs(t, col.Find(filter).Delete(), mongo.ErrUnacknowledgedWrite)
	require.ErrorIs(t, col.Truncate(), mongo.ErrUnacknowledgedWrite)
}

func (s *adapterSuite) TestFindConjunctionBoundaries() {
	t := s.T()
	col := s.Session().Collection("find_conjunction_boundaries")
	t.Cleanup(func() { require.NoError(t, col.Truncate()) })
	for age := 32; age <= 35; age++ {
		_, err := col.Insert(bson.M{"age": age})
		require.NoError(t, err)
	}
	for _, filter := range []db.Result{
		col.Find(db.Cond{"age >": 32, "age <": 35}),
		col.Find(db.Cond{"age": db.Gt(32)}, db.Cond{"age": db.Lt(35)}),
		col.Find(db.Cond{"age": db.Gt(32)}).And(db.Cond{"age": db.Lt(35)}),
	} {
		var rows []struct {
			Age int `bson:"age"`
		}
		require.NoError(t, filter.OrderBy("age").All(&rows))
		require.Len(t, rows, 2)
		require.Equal(t, 33, rows[0].Age)
		require.Equal(t, 34, rows[1].Age)
	}
}
