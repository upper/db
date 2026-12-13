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

// Iterator provides methods for iterating over query results.
// When using Next or NextScan, call Close when finished, including on early
// exit. The SQL iterator also closes its cursor when Next reaches exhaustion
// or encounters a read or mapping error.
type Iterator interface {
	// ResultMapper provides methods to retrieve and map results.
	ResultMapper

	// Scan copies the current row's columns into the destination pointers.
	// Call Next with no arguments before Scan.
	Scan(dest ...interface{}) error

	// NextScan advances the iterator and performs Scan. It returns
	// ErrNoMoreRows on exhaustion, or the query, read or scan error on
	// failure. A Scan error leaves the cursor open.
	NextScan(dest ...interface{}) error

	// ScanOne advances the iterator, performs Scan and closes the iterator.
	ScanOne(dest ...interface{}) error

	// Next advances to the next row. Pass no arguments to prepare for Scan,
	// or pass one pointer to a map or struct to map the row immediately.
	// Passing more than one destination fails.
	// Check Err after Next returns false to distinguish exhaustion from failure.
	Next(dest ...interface{}) bool

	// Err returns the error recorded by the iterator, or nil if none has
	// been recorded. Check Scan and NextScan errors directly.
	Err() error

	// Close releases the cursor and returns any close error.
	Close() error
}
