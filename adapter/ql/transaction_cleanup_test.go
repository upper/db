package ql

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/upper/db/v4/internal/sqladapter"
)

func TestStatementExecTransactionOwnership(t *testing.T) {
	sess, err := Open(ConnectionURL{Scheme: "memory", Database: filepath.Join(t.TempDir(), "tx.db")})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sess.Close()) })

	driver := sess.Driver().(*sql.DB)
	driver.SetMaxOpenConns(1)
	ctx := context.Background()
	adapter := &database{}
	ownedSession := sess.(sqladapter.Session)
	_, err = adapter.StatementExec(ownedSession, ctx, "CREATE TABLE entries (value string)")
	require.NoError(t, err)
	_, err = adapter.StatementExec(ownedSession, ctx, "INSERT INTO entries VALUES (\"committed\")")
	require.NoError(t, err)
	require.Zero(t, driver.Stats().InUse)

	const invalidWrite = "INSERT INTO missing_table VALUES (\"invalid\")"
	tx, err := driver.Begin()
	require.NoError(t, err)
	defer tx.Rollback()
	_, originalErr := tx.Exec(invalidWrite)
	require.Error(t, originalErr)
	wrapper, err := NewTx(tx)
	require.NoError(t, err)
	_, err = adapter.StatementExec(wrapper.(sqladapter.Session), ctx, invalidWrite)
	require.Equal(t, originalErr, err)
	require.NoError(t, wrapper.Close())
	_, err = tx.Exec("INSERT INTO entries VALUES (\"caller\")")
	require.NoError(t, err)
	require.NoError(t, tx.Rollback())

	_, err = adapter.StatementExec(ownedSession, ctx, "INSERT INTO entries VALUES (\"partial\"); "+invalidWrite)
	require.Equal(t, originalErr, err)
	require.Zero(t, driver.Stats().InUse)

	var count int
	require.NoError(t, driver.QueryRow("SELECT count() FROM entries").Scan(&count))
	require.Equal(t, 1, count)
	var value string
	require.NoError(t, driver.QueryRow("SELECT value FROM entries").Scan(&value))
	require.Equal(t, "committed", value)
}
