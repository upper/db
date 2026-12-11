package mongo

import (
	"testing"

	"github.com/stretchr/testify/require"
	db "github.com/upper/db/v4"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestFindPreservesConjunctions(t *testing.T) {
	col := &Collection{}
	cases := []struct {
		name  string
		terms []interface{}
	}{
		{"multiple terms", []interface{}{db.Cond{"age >": 32}, db.Cond{"age <": 35}}},
		{"same field", []interface{}{db.Cond{"age >": 32, "age <": 35}}},
	}
	expected := []bson.M{{"age": bson.M{"$gt": 32}}, {"age": bson.M{"$lt": 35}}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var query *resultQuery
			var err error
			require.NotPanics(t, func() { query, err = col.Find(tc.terms...).(*result).build() })
			require.NoError(t, err)
			filter, ok := query.conditions.(bson.M)
			require.True(t, ok)
			require.Contains(t, filter, "$and")
			require.ElementsMatch(t, expected, filter["$and"])
		})
	}
}

func TestFindChainedAndPreservesGroups(t *testing.T) {
	col := &Collection{}
	group := db.Or(db.Cond{"category": "first"}, db.Cond{"category": "second"})
	filtered := col.Find(db.Cond{"age": db.Gt(32)}).And().And(db.Cond{"age": db.Lt(35)}, group).(*result)
	query, err := filtered.build()
	require.NoError(t, err)
	require.Equal(t, bson.M{"$and": []interface{}{
		bson.M{"age": bson.M{"$gt": 32}},
		bson.M{"age": bson.M{"$lt": 35}},
		bson.M{"$or": []interface{}{
			bson.M{"$and": []interface{}{bson.M{"category": "first"}}},
			bson.M{"$and": []interface{}{bson.M{"category": "second"}}},
		}},
	}}, query.conditions)
}

func TestAndReportsUnsupportedTermsBeforeExecution(t *testing.T) {
	col := &Collection{}
	filtered := col.Find(db.Cond{"category": "first"}).And(db.Cond{"age": 33}, 42)
	require.ErrorContains(t, filtered.Update(bson.M{"label": "changed"}), "unsupported And condition")
	require.ErrorContains(t, filtered.Delete(), "unsupported And condition")
	var row bson.M
	require.False(t, filtered.Next(&row))
	require.ErrorContains(t, filtered.Err(), "unsupported And condition")
}

type bsonFilterCode string

func (bsonFilterCode) ConstraintValue() interface{} { return int32(42) }

func TestFindPreservesNativeBSONValue(t *testing.T) {
	value := bsonFilterCode("0042")
	query, err := (&Collection{}).Find(db.Cond{"code": value}).(*result).build()
	require.NoError(t, err)
	filter, err := bson.Marshal(query.conditions)
	require.NoError(t, err)
	document, err := bson.Marshal(bson.M{"code": value})
	require.NoError(t, err)
	require.Equal(t, document, filter)
	require.Equal(t, "0042", bson.Raw(filter).Lookup("code").StringValue())
}
