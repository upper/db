package sqladapter

import (
	"context"
	"database/sql/driver"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	db "github.com/upper/db/v4"
)

type recordKeyTestSession struct {
	Session
	t *testing.T
}

func (recordKeyTestSession) PrimaryKeys(string) ([]string, error) {
	return []string{"group_id", "entry_id"}, nil
}

func (s recordKeyTestSession) IsTransaction() bool {
	s.t.Fatal("incomplete key reached transaction setup")
	return false
}

func (s recordKeyTestSession) SQL() db.SQL {
	s.t.Fatal("incomplete key reached SQL construction")
	return nil
}

type recordKeyTestRecord struct {
	store db.Store
}

func (r recordKeyTestRecord) Store(db.Session) db.Store {
	return r.store
}

func TestRecordRejectsMissingPrimaryKeyMappings(t *testing.T) {
	sess := &sessionWithContext{}
	col := &collectionWithSession{
		collection: &collection{name: "entries"},
		session:    recordKeyTestSession{t: t},
	}
	base := recordKeyTestRecord{store: col}
	firstMissing := &struct {
		recordKeyTestRecord
		EntryID int `db:"entry_id"`
	}{base, 17}
	lastMissing := &struct {
		recordKeyTestRecord
		GroupID int `db:"group_id"`
	}{base, 23}

	for _, test := range []struct {
		name   string
		record db.Record
	}{
		{"first field", firstMissing},
		{"last field", lastMissing},
	} {
		require.ErrorIs(t, sess.Save(test.record), db.ErrRecordIDIsZero, "Save, missing %s", test.name)
		require.ErrorIs(t, sess.Delete(test.record), db.ErrRecordIDIsZero, "Delete, missing %s", test.name)
		require.ErrorIs(t, col.UpdateReturning(test.record), db.ErrRecordIDIsZero, "UpdateReturning, missing %s", test.name)
	}
	require.ErrorIs(t, col.UpdateReturning(&map[string]int{"entry_id": 17}), db.ErrRecordIDIsZero)
}

type duplicatePrimaryKeyAdapter struct{ transactionContextAdapter }

func (duplicatePrimaryKeyAdapter) PrimaryKeys(Session, string) ([]string, error) {
	return []string{"group_id", "entry_id", "group_id"}, nil
}

func TestRecordAcceptsDuplicatePrimaryKeyMetadata(t *testing.T) {
	beginErr := errors.New("test begin stopped")
	sess := newAcquisitionSession(t, func(context.Context, driver.TxOptions) (driver.Tx, error) {
		return nil, beginErr
	})
	sess.(*sessionWithContext).adapter = duplicatePrimaryKeyAdapter{}
	col := sess.Collection("entries")
	item := &struct {
		recordKeyTestRecord
		GroupID int `db:"group_id"`
		EntryID int `db:"entry_id"`
	}{recordKeyTestRecord{store: col}, 23, 17}

	keys, err := sess.PrimaryKeys(col.Name())
	require.NoError(t, err)
	require.Equal(t, []string{"group_id", "entry_id"}, keys)
	cond, err := recordID(col, item)
	require.NoError(t, err)
	require.Equal(t, db.Cond{"group_id": 23, "entry_id": 17}, cond)
	require.ErrorIs(t, col.UpdateReturning(item), beginErr)
}
