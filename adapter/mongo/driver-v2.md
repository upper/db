# Migrate to MongoDB Go Driver v2

The adapter uses MongoDB Go Driver v2.10.1. Use Go 1.25 or newer and MongoDB
Server 4.4 or newer.

Update caller code that uses driver types.

| Where you use the driver | What to change |
| --- | --- |
| `session.Driver()` | Assert `*mongo.Client` from `go.mongodb.org/mongo-driver/v2/mongo`. |
| Inserts, updates, decoded results and values in `db.Cond` | Import BSON types from `go.mongodb.org/mongo-driver/v2/bson`. |
| Generated IDs from `InsertResult.ID()` and model fields using `primitive.ObjectID` | Use `bson.ObjectID`, `bson.NewObjectID` and `bson.ObjectIDFromHex` from the v2 BSON package. |
| Errors that refer to MongoDB driver types or sentinels | Use the corresponding v2 driver types or sentinels. For unacknowledged writes through the adapter, use `mongo.ErrUnacknowledgedWrite` from `github.com/upper/db/v4/adapter/mongo`. |

For example, pass an ObjectID value to a filter on a BSON `_id` field.

```go
import (
	db "github.com/upper/db/v4"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func findByID(collection db.Collection, hexID string, dst any) error {
	id, err := bson.ObjectIDFromHex(hexID)
	if err != nil {
		return err
	}
	return collection.Find(db.Cond{"_id": id}).One(dst)
}
```

When v2 decodes a nested document into an `any` value inside a `bson.M` or
`map[string]any`, it returns a `bson.D`. Update code that type-asserts nested
maps, or decode into a struct with explicitly typed fields. The adapter
continues decoding BSON ObjectIDs into hexadecimal strings for destination
fields of type `string`.

Remove `wTimeoutMS` and its legacy alias `wTimeout` from connection URLs before
opening a session. Driver v2 has removed these write-acknowledgment timeout
options, and the adapter rejects them at open. If you need an operation-wide
deadline, review `timeoutMS` separately because it also covers other phases of
an operation.

See the [driver migration guide](https://github.com/mongodb/mongo-go-driver/blob/v2.10.1/docs/migration-2.0.md)
for driver calls, options and custom BSON codecs that your application uses
directly.
