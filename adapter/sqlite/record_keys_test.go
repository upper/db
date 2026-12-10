package sqlite

import (
	"testing"

	"github.com/stretchr/testify/require"
	db "github.com/upper/db/v4"
)

type compositeKeyEntry struct {
	EntryID int    `db:"entry_id"`
	GroupID int    `db:"group_id"`
	Value   string `db:"value"`
}

func (compositeKeyEntry) Store(sess db.Session) db.Store {
	return sess.Collection("composite_entries")
}

func TestSaveAndDeleteWithCompleteCompositeKey(t *testing.T) {
	sess, driver := openTransactionTestDB(t)
	_, err := driver.Exec(`CREATE TABLE composite_entries (
		group_id INTEGER, entry_id INTEGER, value TEXT, label TEXT DEFAULT 'from database',
		PRIMARY KEY (group_id, entry_id)
	)`)
	require.NoError(t, err)

	entry := compositeKeyEntry{GroupID: 10, EntryID: 11, Value: "original"}
	sameGroup := compositeKeyEntry{GroupID: 10, EntryID: 12, Value: "same group"}
	sameEntry := compositeKeyEntry{GroupID: 11, EntryID: 11, Value: "same entry"}
	require.NoError(t, sess.Save(&entry))
	require.NoError(t, sess.Save(&sameGroup))
	require.NoError(t, sess.Save(&sameEntry))

	entry.Value = "updated"
	require.NoError(t, sess.Save(&entry))
	var entries []compositeKeyEntry
	collection := entry.Store(sess)
	require.NoError(t, collection.Find().OrderBy("group_id", "entry_id").All(&entries))
	require.Equal(t, []compositeKeyEntry{entry, sameGroup, sameEntry}, entries)

	update := map[string]interface{}{"group_id": entry.GroupID, "entry_id": entry.EntryID, "value": "map update"}
	require.NoError(t, collection.UpdateReturning(&update))
	require.Equal(t, "from database", update["label"])
	entry.Value = "map update"
	require.NoError(t, collection.Find().OrderBy("group_id", "entry_id").All(&entries))
	require.Equal(t, []compositeKeyEntry{entry, sameGroup, sameEntry}, entries)

	require.NoError(t, sess.Delete(&entry))
	require.NoError(t, collection.Find().OrderBy("group_id", "entry_id").All(&entries))
	require.Equal(t, []compositeKeyEntry{sameGroup, sameEntry}, entries)
}

type generatedKeyEntry struct {
	Value string `db:"value"`
}

func (generatedKeyEntry) Store(sess db.Session) db.Store {
	return sess.Collection("entries")
}

func TestSaveWithOmittedGeneratedKey(t *testing.T) {
	sess, driver := openTransactionTestDB(t)
	require.NoError(t, sess.Save(&generatedKeyEntry{Value: "created"}))

	var id int
	var value string
	require.NoError(t, driver.QueryRow("SELECT id, value FROM entries").Scan(&id, &value))
	require.Positive(t, id)
	require.Equal(t, "created", value)
}

type EmbeddedGeneratedKey struct {
	ID int64 `db:"id,omitempty"`
}

type embeddedKeyEntry struct {
	*EmbeddedGeneratedKey
	Value string `db:"value"`
}

func (embeddedKeyEntry) Store(sess db.Session) db.Store {
	return sess.Collection("entries")
}

func TestSaveWithGeneratedKeyInNilEmbeddedStruct(t *testing.T) {
	sess, driver := openTransactionTestDB(t)
	entry := embeddedKeyEntry{Value: "created"}
	require.NoError(t, sess.Save(&entry))
	require.NotNil(t, entry.EmbeddedGeneratedKey)
	require.Positive(t, entry.ID)

	var value string
	require.NoError(t, driver.QueryRow("SELECT value FROM entries WHERE id = ?", entry.ID).Scan(&value))
	require.Equal(t, "created", value)
}
