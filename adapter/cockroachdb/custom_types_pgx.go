//go:build !pq
// +build !pq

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

package cockroachdb

import (
	"database/sql/driver"
	"encoding/json"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/upper/db/v4/internal/pgxcodec"
)

// JSONB represents a PostgreSQL's JSONB value:
// https://www.postgresql.org/docs/9.6/static/datatype-json.html. JSONB
// satisfies sqlbuilder.ScannerValuer.
type JSONB struct {
	Data interface{}
}

// MarshalJSON encodes the wrapper value as JSON.
func (j JSONB) MarshalJSON() ([]byte, error) {
	data, err := pgxcodec.EncodeJSON(j.Data)
	if err == nil && data == nil {
		return []byte("null"), nil
	}
	return data, err
}

// UnmarshalJSON decodes the given JSON into the wrapped value.
func (j *JSONB) UnmarshalJSON(b []byte) error {
	var data interface{}
	if b != nil {
		if err := json.Unmarshal(b, &data); err != nil {
			return err
		}
	}

	j.Data = data
	return nil
}

// Scan satisfies the sql.Scanner interface.
func (j *JSONB) Scan(src interface{}) error {
	return pgxcodec.ScanJSON(&j.Data, src)
}

// Value satisfies the driver.Valuer interface.
func (j JSONB) Value() (driver.Value, error) {
	data, err := pgxcodec.EncodeJSON(j.Data)
	if err != nil || data == nil {
		return nil, err
	}
	return data, nil
}

// StringArray represents a one-dimensional array of strings (`[]string{}`)
// that is compatible with PostgreSQL's text array (`text[]`). StringArray
// satisfies sqlbuilder.ScannerValuer.
type StringArray []string

// Value satisfies the driver.Valuer interface.
func (a StringArray) Value() (driver.Value, error) {
	return pgxcodec.ArrayValue(pgtype.TextArrayOID, []string(a))
}

// Scan satisfies the sql.Scanner interface.
func (sa *StringArray) Scan(src interface{}) error {
	return pgxcodec.ScanArray(pgtype.TextArrayOID, sa, src)
}

type Bytea []byte

func (b Bytea) Value() (driver.Value, error) {
	if b == nil {
		return nil, nil
	}
	return []byte(b), nil
}

func (b *Bytea) Scan(src interface{}) error {
	data, err := pgxcodec.ScanBytea(src)
	if err != nil {
		return err
	}

	*b = Bytea(data)
	return nil
}

// ByteaArray represents a one-dimensional array of byte slices (`[][]byte{}`)
// that is compatible with PostgreSQL's bytea array (`bytea[]`). ByteaArray
// satisfies sqlbuilder.ScannerValuer.
type ByteaArray [][]byte

// Value satisfies the driver.Valuer interface.
func (a ByteaArray) Value() (driver.Value, error) {
	return pgxcodec.ArrayValue(pgtype.ByteaArrayOID, [][]byte(a))
}

// Scan satisfies the sql.Scanner interface.
func (ba *ByteaArray) Scan(src interface{}) error {
	return pgxcodec.ScanArray(pgtype.ByteaArrayOID, ba, src)
}

// Int64Array represents a one-dimensional array of int64s (`[]int64{}`) that
// is compatible with PostgreSQL's bigint array (`bigint[]`). Int64Array
// satisfies sqlbuilder.ScannerValuer.
type Int64Array []int64

// Value satisfies the driver.Valuer interface.
func (i64a Int64Array) Value() (driver.Value, error) {
	return pgxcodec.ArrayValue(pgtype.Int8ArrayOID, []int64(i64a))
}

// Scan satisfies the sql.Scanner interface.
func (i64a *Int64Array) Scan(src interface{}) error {
	return pgxcodec.ScanArray(pgtype.Int8ArrayOID, i64a, src)
}

// Int32Array represents a one-dimensional array of int32s (`[]int32{}`) that
// is compatible with PostgreSQL's integer array (`integer[]`). Int32Array
// satisfies sqlbuilder.ScannerValuer.
type Int32Array []int32

// Value satisfies the driver.Valuer interface.
func (i32a Int32Array) Value() (driver.Value, error) {
	return pgxcodec.ArrayValue(pgtype.Int4ArrayOID, []int32(i32a))
}

// Scan satisfies the sql.Scanner interface.
func (i32a *Int32Array) Scan(src interface{}) error {
	return pgxcodec.ScanArray(pgtype.Int4ArrayOID, i32a, src)
}

// Float64Array represents a one-dimensional array of float64s (`[]float64{}`)
// that is compatible with PostgreSQL's double precision array (`double
// precision[]`). Float64Array satisfies sqlbuilder.ScannerValuer.
type Float64Array []float64

// Value satisfies the driver.Valuer interface.
func (f64a Float64Array) Value() (driver.Value, error) {
	return pgxcodec.ArrayValue(pgtype.Float8ArrayOID, []float64(f64a))
}

// Scan satisfies the sql.Scanner interface.
func (f64a *Float64Array) Scan(src interface{}) error {
	return pgxcodec.ScanArray(pgtype.Float8ArrayOID, f64a, src)
}

// Float32Array represents a one-dimensional array of float32s (`[]float32{}`)
// that is compatible with PostgreSQL's double precision array (`double
// precision[]`). Float32Array satisfies sqlbuilder.ScannerValuer.
type Float32Array []float32

// Value satisfies the driver.Valuer interface.
func (f32a Float32Array) Value() (driver.Value, error) {
	return pgxcodec.ArrayValue(pgtype.Float8ArrayOID, []float32(f32a))
}

// Scan satisfies the sql.Scanner interface.
func (f32a *Float32Array) Scan(src interface{}) error {
	return pgxcodec.ScanArray(pgtype.Float8ArrayOID, f32a, src)
}

// BoolArray represents a one-dimensional array of booleans (`[]bool{}`) that
// is compatible with PostgreSQL's boolean array (`boolean[]`). BoolArray
// satisfies sqlbuilder.ScannerValuer.
type BoolArray []bool

// Value satisfies the driver.Valuer interface.
func (ba BoolArray) Value() (driver.Value, error) {
	return pgxcodec.ArrayValue(pgtype.BoolArrayOID, []bool(ba))
}

// Scan satisfies the sql.Scanner interface.
func (ba *BoolArray) Scan(src interface{}) error {
	return pgxcodec.ScanArray(pgtype.BoolArrayOID, ba, src)
}
