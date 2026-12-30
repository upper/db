//go:build integration

package mysql_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"

	db "github.com/upper/db/v4"
	"github.com/upper/db/v4/adapter/mysql"
)

// TestBinaryScan_Issue78 writes and reads []byte values in BINARY, VARBINARY
// and BLOB columns in both []byte modes.
func (s *AdapterTests) TestBinaryScan_Issue78() {
	// Both sessions are opened from the same settings, including the same
	// Options map; only the Go-level option differs.
	open := func(raw bool) db.Session {
		sess, err := mysql.OpenWith(s.connURL, mysql.RawBytes(raw))
		s.Require().NoError(err)
		return sess
	}
	legacySess := open(false)
	defer func() { s.NoError(legacySess.Close()) }()
	rawSess := open(true)
	defer func() { s.NoError(rawSess.Close()) }()

	const table = "binary_scan_issue78"
	_, err := legacySess.SQL().Exec(`DROP TABLE IF EXISTS ` + table)
	s.Require().NoError(err)
	_, err = legacySess.SQL().Exec(`CREATE TABLE ` + table + ` (
		id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
		PRIMARY KEY(id),
		fixed BINARY(60),
		variable VARBINARY(60),
		large BLOB
	)`)
	s.Require().NoError(err)
	defer func() {
		_, err := legacySess.SQL().Exec(`DROP TABLE IF EXISTS ` + table)
		s.NoError(err)
	}()

	type row struct {
		ID       uint64 `db:"id,omitempty"`
		Fixed    []byte `db:"fixed"`
		Variable []byte `db:"variable"`
		Large    []byte `db:"large"`
	}
	// MySQL right-pads BINARY(n) values with 0x00 bytes up to n.
	pad := func(b []byte) []byte {
		return append(append([]byte{}, b...), bytes.Repeat([]byte{0x00}, 60-len(b))...)
	}
	// stored reads the bytes in the table with database/sql only.
	stored := func(id interface{}) row {
		var r row
		rows, err := legacySess.SQL().Query(`SELECT fixed, variable, large FROM `+table+` WHERE id = ?`, id)
		s.Require().NoError(err)
		s.Require().True(rows.Next())
		s.Require().NoError(rows.Scan(&r.Fixed, &r.Variable, &r.Large))
		s.Require().NoError(rows.Close())
		return r
	}

	// Legacy mode: []byte is stored as a quoted base64 JSON string. The value
	// looks like quoted base64 itself.
	lookalike := []byte(`"QQ=="`)
	quoted := []byte(`"` + base64.StdEncoding.EncodeToString(lookalike) + `"`)

	res, err := legacySess.Collection(table).Insert(row{Fixed: lookalike, Variable: lookalike, Large: nil})
	s.Require().NoError(err)
	legacyID := res.ID()

	got := stored(legacyID)
	s.Equal(pad(quoted), got.Fixed, "legacy stored: binary(60)")
	s.Equal(quoted, got.Variable, "legacy stored: varbinary(60)")
	s.Equal([]byte("null"), got.Large, "legacy stored: blob")

	var legacyRead struct {
		Variable []byte `db:"variable"`
		Large    []byte `db:"large"`
	}
	s.Require().NoError(legacySess.Collection(table).Find(legacyID).Select("variable", "large").One(&legacyRead))
	s.Equal(lookalike, legacyRead.Variable, "legacy read: varbinary(60)")
	s.Nil(legacyRead.Large, "legacy read: blob")

	// Legacy mode cannot read BINARY(n): the zero padding is not JSON.
	var legacyFull row
	s.Error(legacySess.Collection(table).Find(legacyID).One(&legacyFull), "legacy read: binary(60)")

	// Raw mode: bytes that are not JSON or UTF-8 round-trip unchanged.
	data := []byte{0x00, 0x01, 0x7f, 0x80, 0xfe, 0xff, '"', '{'}
	check := func(label string, got row) {
		s.Equal(pad(data), got.Fixed, label+": binary(60)")
		s.Equal(data, got.Variable, label+": varbinary(60)")
		s.Equal(data, got.Large, label+": blob")
	}

	rawCol := rawSess.Collection(table)
	res, err = rawCol.Insert(row{Fixed: data, Variable: data, Large: data})
	s.Require().NoError(err)
	rawID := res.ID()

	check("raw stored", stored(rawID))

	var one row
	s.Require().NoError(rawCol.Find(rawID).One(&one))
	check("raw Collection.Find().One", one)

	var all []row
	s.Require().NoError(rawSess.SQL().Select("*").From(table).Where("id = ?", rawID).Iterator().All(&all))
	s.Require().Len(all, 1)
	check("raw SQL().Select().Iterator().All", all[0])

	var m map[string]interface{}
	s.Require().NoError(rawCol.Find(rawID).One(&m))
	s.Equal(pad(data), m["fixed"], "raw map: binary(60)")
	s.Equal(data, m["variable"], "raw map: varbinary(60)")
	s.Equal(data, m["large"], "raw map: blob")

	// The mode is not part of the connection URL.
	s.Equal(s.connURL.String(), rawSess.ConnectionURL().String())

	// write inserts a value tagged by tag through sess and, in raw mode, reads
	// it back through sess.
	write := func(label string, sess db.Session, raw bool, tag byte) interface{} {
		value := []byte{tag, 0x00, 0xff, '"'}
		res, err := sess.Collection(table).Insert(row{Fixed: value, Variable: value, Large: value})
		s.Require().NoError(err, label)
		if raw {
			var r row
			s.Require().NoError(sess.Collection(table).Find(res.ID()).One(&r), label)
			s.Equal(pad(value), r.Fixed, label+": read binary(60)")
			s.Equal(value, r.Variable, label+": read varbinary(60)")
			s.Equal(value, r.Large, label+": read blob")
		}
		return res.ID()
	}
	// checkStored checks the bytes in the table for a value written by write.
	checkStored := func(label string, id interface{}, raw bool, tag byte) {
		want := []byte{tag, 0x00, 0xff, '"'}
		if !raw {
			want = []byte(`"` + base64.StdEncoding.EncodeToString(want) + `"`)
		}
		got := stored(id)
		s.Equal(pad(want), got.Fixed, label+": stored binary(60)")
		s.Equal(want, got.Variable, label+": stored varbinary(60)")
		s.Equal(want, got.Large, label+": stored blob")
	}

	// Reopening from a session's URL takes the mode passed again; without the
	// option, it is the default.
	reopened, err := mysql.OpenWith(rawSess.ConnectionURL(), mysql.RawBytes(true))
	s.Require().NoError(err)
	checkStored("reopened raw", write("reopened raw", reopened, true, 1), true, 1)
	s.Require().NoError(reopened.Close())
	reopened, err = mysql.Open(rawSess.ConnectionURL())
	s.Require().NoError(err)
	checkStored("reopened default", write("reopened default", reopened, mysql.DefaultRawBytes, 2), mysql.DefaultRawBytes, 2)
	s.Require().NoError(reopened.Close())

	// db.Open cannot carry adapter options and uses the default.
	viaRegistry, err := db.Open(mysql.Adapter, rawSess.ConnectionURL())
	s.Require().NoError(err)
	checkStored("db.Open", write("db.Open", viaRegistry, mysql.DefaultRawBytes, 3), mysql.DefaultRawBytes, 3)
	s.Require().NoError(viaRegistry.Close())

	// Transactions and WithContext share the session's adapter.
	var txID interface{}
	s.Require().NoError(rawSess.Tx(func(tx db.Session) error {
		txID = write("Tx", tx, true, 4)
		return nil
	}))
	checkStored("Tx", txID, true, 4)
	checkStored("WithContext", write("WithContext", rawSess.WithContext(context.Background()), true, 5), true, 5)

	// mysql.New and mysql.NewTx take the same option.
	for _, tc := range []struct {
		label string
		opts  []mysql.Option
		raw   bool
		tag   byte
	}{
		{"mysql.NewWith raw", []mysql.Option{mysql.RawBytes(true)}, true, 6},
		{"mysql.New default", nil, mysql.DefaultRawBytes, 7},
	} {
		sqlDB, err := sql.Open("mysql", s.connURL.String())
		s.Require().NoError(err)
		var wrapped db.Session
		if tc.opts == nil {
			wrapped, err = mysql.New(sqlDB)
		} else {
			wrapped, err = mysql.NewWith(sqlDB, tc.opts...)
		}
		s.Require().NoError(err)
		checkStored(tc.label, write(tc.label, wrapped, tc.raw, tc.tag), tc.raw, tc.tag)
		s.Require().NoError(wrapped.Close())
	}
	for _, tc := range []struct {
		label string
		opts  []mysql.Option
		raw   bool
		tag   byte
	}{
		{"mysql.NewTxWith raw", []mysql.Option{mysql.RawBytes(true)}, true, 8},
		{"mysql.NewTx default", nil, mysql.DefaultRawBytes, 9},
	} {
		sqlDB, err := sql.Open("mysql", s.connURL.String())
		s.Require().NoError(err)
		sqlTx, err := sqlDB.Begin()
		s.Require().NoError(err)
		var wrappedTx interface {
			db.Session
			Commit() error
		}
		if tc.opts == nil {
			wrappedTx, err = mysql.NewTx(sqlTx)
		} else {
			wrappedTx, err = mysql.NewTxWith(sqlTx, tc.opts...)
		}
		s.Require().NoError(err)
		id := write(tc.label, wrappedTx, tc.raw, tc.tag)
		s.Require().NoError(wrappedTx.Commit())
		checkStored(tc.label, id, tc.raw, tc.tag)
		s.Require().NoError(sqlDB.Close())
	}

	// Nothing a caller holds can change an open session's mode: changing the
	// shared settings and opening another session in the other mode leaves
	// rawSess in raw mode.
	s.connURL.Options["timeout"] = "30s"
	other := open(false)
	checkStored("other session", write("other session", other, false, 10), false, 10)
	s.Require().NoError(other.Close())
	delete(s.connURL.Options, "timeout")
	checkStored("raw session after reuse", write("raw session after reuse", rawSess, true, 11), true, 11)

	// Mixed: a row written in legacy mode reads as its stored text in raw mode.
	var mixed row
	s.Require().NoError(rawCol.Find(legacyID).One(&mixed))
	s.Equal(pad(quoted), mixed.Fixed, "mixed: binary(60)")
	s.Equal(quoted, mixed.Variable, "mixed: varbinary(60)")
	s.Equal([]byte("null"), mixed.Large, "mixed: blob")
}
