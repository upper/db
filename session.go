// Copyright (c) 2012-present The upper.io/db authors. All rights reserved.
//
// Permission is hereby granted, free of charge, to any person obtaining
// a copy of this software and associated documentation files (the
// "Software"), to deal in the Software without restriction, including
// without limitation the rights to use, copy, modify, merge, publish,
// distribute, sublicense, and/or sell copies of the Software, and to
// permit persons to whom the Software is furnished to do so, subject to
// the following conditions:
//
// The above copyright notice and this permission notice shall be
// included in all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND,
// EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
// MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND
// NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE
// LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION
// OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION
// WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

package db

import (
	"context"
	"database/sql"
)

// Session is an interface that defines methods for database adapters.
type Session interface {
	// ConnectionURL returns the DSN that was used to set up the adapter.
	ConnectionURL() ConnectionURL

	// Name returns the name of the database.
	Name() string

	// Ping returns an error if the DBMS could not be reached.
	Ping() error

	// Collection receives a table name and returns a collection reference. The
	// information retrieved from a collection is cached.
	Collection(name string) Collection

	// Collections returns a collection reference of all non system tables on the
	// database.
	Collections() ([]Collection, error)

	// Save creates or updates a record.
	Save(record Record) error

	// Get retrieves a record that matches the given condition.
	Get(record Record, cond interface{}) error

	// Delete deletes a record.
	Delete(record Record) error

	// Reset resets all the caching mechanisms the adapter is using.
	Reset()

	// Close terminates the currently active connection to the DBMS and clears
	// all caches.
	Close() error

	// Driver returns the underlying driver of the adapter as an interface.
	//
	// Use a type assertion to access the underlying driver.
	//
	// Example:
	//  internalSQLDriver := sess.Driver().(*sql.DB)
	Driver() interface{}

	// SQL returns a special interface for SQL databases.
	SQL() SQL

	// Tx runs fn in a transaction using the session's default context.
	// See TxContext for completion, retry and adapter behavior, and for a
	// known limitation with a driver.Valuer that panics.
	Tx(fn func(sess Session) error) error

	// TxContext runs fn in a transaction using ctx and opts. It attempts to
	// commit if fn returns nil and rolls back if fn returns an error. The
	// transaction is closed automatically.
	//
	// SQL adapters can retry after ErrTransactionAborted, so fn may run more
	// than once. MaxTransactionRetries counts all attempts, including the
	// initial attempt. SQL sessions return ErrAlreadyWithinTransaction when
	// called from an active transaction. The MongoDB adapter returns
	// ErrNotSupportedByAdapter.
	//
	// If fn panics, TxContext waits a few seconds at most for the rollback and
	// then lets the panic continue with its original value. This bounds a known
	// limitation of Go's database/sql: after the Value method of a
	// driver.Valuer argument panics in a query (not an exec statement) on the
	// transaction, database/sql keeps a lock that the rollback waits for
	// forever. In that case the rollback never reaches the driver and the
	// transaction's connection is not returned to the pool; closing the *sql.DB
	// does not close that connection either. The transaction and its locks can
	// stay open on the server until the underlying connection ends or the
	// server terminates the transaction. Transactions the caller manages
	// directly, with its own *sql.Tx or an adapter's NewTx function, are not
	// covered: their Rollback still blocks. Outside a transaction the panic
	// propagates, but the query's connection is also lost. A Value method must
	// not panic: return an error instead, or recover inside Value.
	TxContext(ctx context.Context, fn func(sess Session) error, opts *sql.TxOptions) error

	// Context returns the session's default context.
	Context() context.Context

	// WithContext returns a session wrapper with ctx as its default context.
	// The wrapper shares the underlying connection and settings with the
	// original session. Closing the wrapper can close their shared connection.
	// SQL sessions require a non-nil context.
	WithContext(ctx context.Context) Session

	Settings
}
