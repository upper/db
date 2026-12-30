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

package mysql

import (
	"database/sql"

	db "github.com/upper/db/v4"
	"github.com/upper/db/v4/internal/sqladapter"
	"github.com/upper/db/v4/internal/sqlbuilder"
)

// Adapter is the public name of the adapter.
const Adapter = `mysql`

// defaultRawBytes is the []byte mode of a session opened without the
// RawBytes option, including sessions opened with db.Open. Change it to true
// to make raw bytes the default.
const defaultRawBytes = false

// The adapter registered for db.Open uses the default []byte mode.
var registeredAdapter = sqladapter.RegisterAdapter(Adapter, &database{rawBytes: defaultRawBytes})

// Option configures a session when it is created. The setting is fixed for
// the life of the session and is inherited by its transactions.
type Option func(*options)

type options struct {
	rawBytes bool
}

// RawBytes selects how the session stores []byte values. With true, []byte
// values are read and written as raw bytes, which suits BINARY, VARBINARY and
// BLOB columns. With false, they are encoded as quoted base64 JSON strings,
// as in earlier v4 releases. Rows written with false read back as that
// base64 text in a session opened with true.
func RawBytes(enabled bool) Option {
	return func(o *options) {
		o.rawBytes = enabled
	}
}

// newAdapter returns the adapter value for one session. Each session gets its
// own value, which nothing changes after the session is created.
func newAdapter(opts []Option) *database {
	o := options{rawBytes: defaultRawBytes}
	for _, opt := range opts {
		opt(&o)
	}
	return &database{rawBytes: o.rawBytes}
}

// Open establishes a connection to the database server and returns a
// db.Session instance (which is compatible with db.Session).
func Open(connURL db.ConnectionURL) (db.Session, error) {
	return OpenWith(connURL)
}

// OpenWith is like Open, with session options such as RawBytes.
func OpenWith(connURL db.ConnectionURL, opts ...Option) (db.Session, error) {
	sess := sqladapter.NewSession(connURL, newAdapter(opts))
	if err := sess.Open(); err != nil {
		return nil, err
	}
	return sess, nil
}

// NewTx creates a sqlbuilder.Tx instance by wrapping a *sql.Tx value.
func NewTx(sqlTx *sql.Tx) (sqlbuilder.Tx, error) {
	return NewTxWith(sqlTx)
}

// NewTxWith is like NewTx, with session options such as RawBytes.
func NewTxWith(sqlTx *sql.Tx, opts ...Option) (sqlbuilder.Tx, error) {
	return sqladapter.NewTx(newAdapter(opts), sqlTx)
}

// New creates a sqlbuilder.Sesion instance by wrapping a *sql.DB value.
func New(sqlDB *sql.DB) (db.Session, error) {
	return NewWith(sqlDB)
}

// NewWith is like New, with session options such as RawBytes.
func NewWith(sqlDB *sql.DB, opts ...Option) (db.Session, error) {
	sess := sqladapter.NewSession(nil, newAdapter(opts))
	if err := sess.BindDB(sqlDB); err != nil {
		return nil, err
	}
	return sess, nil
}
