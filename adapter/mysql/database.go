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

// Package mysql wraps the github.com/go-sql-driver/mysql MySQL driver. See
// https://github.com/upper/db/adapter/mysql for documentation, particularities and usage
// examples.
//
// Rows fetched into a map[string]interface{} keep the values that the driver
// returns, and the driver can return a different type for the same column on
// the text protocol (a query without arguments) and on the binary protocol (a
// prepared statement). For example, signed INT, BIGINT and TINYINT(1) columns
// arrive as int64 and DOUBLE as float64; with parseTime=true, DATE, DATETIME
// and TIMESTAMP arrive as time.Time. CHAR, VARCHAR, TEXT, DECIMAL and binary
// columns arrive as []byte. Exceptions include TIME, which arrives as []byte
// even with parseTime=true, and a BIGINT UNSIGNED value above the int64 range,
// which arrives as uint64 on the text protocol and as []byte on the binary
// protocol. To get stable types, fetch into a struct, or into a map whose
// value type is the wanted type, such as map[string]string.
package mysql

import (
	"reflect"
	"strings"

	"database/sql"

	_ "github.com/go-sql-driver/mysql" // MySQL driver.
	db "github.com/upper/db/v4"
	"github.com/upper/db/v4/internal/sqladapter"
	"github.com/upper/db/v4/internal/sqladapter/exql"
)

// database is the actual implementation of Database
type database struct {
	// rawBytes passes []byte values to the driver unchanged instead of
	// encoding them as JSON. It is set when the session is created and never
	// changed. See RawBytes.
	rawBytes bool
}

func (*database) Template() *exql.Template {
	return template
}

func (*database) OpenDSN(sess sqladapter.Session, dsn string) (*sql.DB, error) {
	return sql.Open("mysql", dsn)
}

func (*database) Collections(sess sqladapter.Session) (collections []string, err error) {
	q := sess.SQL().
		Select("table_name").
		From("information_schema.tables").
		Where("table_schema = ?", sess.Name())

	iter := q.Iterator()
	defer iter.Close()

	for iter.Next() {
		var tableName string
		if err := iter.Scan(&tableName); err != nil {
			return nil, err
		}
		collections = append(collections, tableName)
	}
	if err := iter.Err(); err != nil {
		return nil, err
	}

	return collections, nil
}

func (d *database) ConvertValue(in interface{}) interface{} {
	if d.rawBytes {
		switch in.(type) {
		case []byte, *[]byte:
			return in
		}
	}

	switch v := in.(type) {
	case *map[string]interface{}:
		return (*JSONMap)(v)

	case map[string]interface{}:
		return (*JSONMap)(&v)
	}

	value := reflect.ValueOf(in)
	switch reflect.Indirect(value).Kind() {
	case reflect.Map:
		if value.Kind() == reflect.Pointer {
			return &jsonMapPointer{JSON{in}}
		}
		return &JSON{in}
	case reflect.Slice:
		return &JSON{in}
	}

	return in
}

type jsonMapPointer struct {
	JSON
}

func (j *jsonMapPointer) Scan(src interface{}) error {
	// Start with a fresh map so a new row replaces the old keys.
	reflect.ValueOf(j.V).Elem().SetZero()
	return j.JSON.Scan(src)
}

func (*database) Err(err error) error {
	if err != nil {
		// This error is not exported so we have to check it by its string value.
		s := err.Error()
		if strings.Contains(s, `many connections`) {
			return db.ErrTooManyClients
		}
	}
	return err
}

func (*database) NewCollection() sqladapter.CollectionAdapter {
	return &collectionAdapter{}
}

func (*database) LookupName(sess sqladapter.Session) (string, error) {
	q := sess.SQL().
		Select(db.Raw("DATABASE() AS name"))

	iter := q.Iterator()
	defer iter.Close()

	if iter.Next() {
		var name string
		if err := iter.Scan(&name); err != nil {
			return "", err
		}
		return name, nil
	}

	return "", iter.Err()
}

func (*database) TableExists(sess sqladapter.Session, name string) error {
	q := sess.SQL().
		Select("table_name").
		From("information_schema.tables").
		Where("table_schema = ? AND table_name = ?", sess.Name(), name)

	iter := q.Iterator()
	defer iter.Close()

	if iter.Next() {
		var name string
		if err := iter.Scan(&name); err != nil {
			return err
		}
		return nil
	}
	if err := iter.Err(); err != nil {
		return err
	}

	return db.ErrCollectionDoesNotExist
}

func (*database) PrimaryKeys(sess sqladapter.Session, tableName string) ([]string, error) {
	q := sess.SQL().
		Select("k.column_name").
		From("information_schema.key_column_usage AS k").
		Where(`
			k.constraint_name = 'PRIMARY'
			AND k.table_schema = ?
			AND k.table_name = ?
		`, sess.Name(), tableName).
		OrderBy("k.ordinal_position")

	iter := q.Iterator()
	defer iter.Close()

	pk := []string{}

	for iter.Next() {
		var k string
		if err := iter.Scan(&k); err != nil {
			return nil, err
		}
		pk = append(pk, k)
	}
	if err := iter.Err(); err != nil {
		return nil, err
	}

	return pk, nil
}
