//go:build integration

package mysql_test

import (
	"fmt"
	"sort"
	"strings"
	"time"

	db "github.com/upper/db/v4"
)

const mapValueTypesTable = "map_value_types_79"

var mapValueTypesColumns = []string{
	"c_int", "c_bigint", "c_varchar", "c_text", "c_double",
	"c_decimal", "c_datetime", "c_bool", "c_blob",
}

// TestMapValueTypes checks the Go type of every value that a MySQL query
// returns when its rows are fetched into []map[string]interface{}, on the raw
// query, builder and collection paths, with the statement cache off and on.
func (s *AdapterTests) TestMapValueTypes() {
	sess := s.Session()

	batch := []string{
		"DROP TABLE IF EXISTS " + mapValueTypesTable,
		`CREATE TABLE ` + mapValueTypesTable + ` (
			id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
			c_int INT,
			c_bigint BIGINT,
			c_varchar VARCHAR(40),
			c_text TEXT,
			c_double DOUBLE,
			c_decimal DECIMAL(10,2),
			c_datetime DATETIME,
			c_bool TINYINT(1),
			c_blob BLOB
		)`,
		`INSERT INTO ` + mapValueTypesTable + `
			(c_int, c_bigint, c_varchar, c_text, c_double, c_decimal, c_datetime, c_bool, c_blob)
			VALUES (7, 9000000000, 'name', 'long text', 1.5, 12.34, '2020-01-02 03:04:05', 1, X'0001FF')`,
	}
	for _, query := range batch {
		_, err := sess.SQL().Exec(query)
		s.Require().NoError(err)
	}
	defer func() {
		_, err := sess.SQL().Exec("DROP TABLE IF EXISTS " + mapValueTypesTable)
		s.NoError(err)
	}()

	columnList := strings.Join(mapValueTypesColumns, ", ")

	paths := map[string]func() ([]map[string]interface{}, error){
		"raw Query + NewIterator": func() ([]map[string]interface{}, error) {
			var out []map[string]interface{}
			rows, err := sess.SQL().Query("SELECT " + columnList + " FROM " + mapValueTypesTable)
			if err != nil {
				return nil, err
			}
			err = sess.SQL().NewIterator(rows).All(&out)
			return out, err
		},
		"raw Query with argument + NewIterator": func() ([]map[string]interface{}, error) {
			var out []map[string]interface{}
			rows, err := sess.SQL().Query("SELECT "+columnList+" FROM "+mapValueTypesTable+" WHERE id > ?", 0)
			if err != nil {
				return nil, err
			}
			err = sess.SQL().NewIterator(rows).All(&out)
			return out, err
		},
		"builder Select": func() ([]map[string]interface{}, error) {
			var out []map[string]interface{}
			err := sess.SQL().Select(columnsAsInterfaces()...).From(mapValueTypesTable).Iterator().All(&out)
			return out, err
		},
		"collection Find": func() ([]map[string]interface{}, error) {
			var out []map[string]interface{}
			err := sess.Collection(mapValueTypesTable).Find().Select(columnsAsInterfaces()...).All(&out)
			return out, err
		},
		"collection Find with condition": func() ([]map[string]interface{}, error) {
			var out []map[string]interface{}
			err := sess.Collection(mapValueTypesTable).Find(db.Cond{"id >": 0}).Select(columnsAsInterfaces()...).All(&out)
			return out, err
		},
	}

	// The driver returns these types on the text and on the binary protocol,
	// so every path agrees. Character, text and DECIMAL columns are []byte.
	expected := map[string]interface{}{
		"c_int":      int64(7),
		"c_bigint":   int64(9000000000),
		"c_varchar":  []byte("name"),
		"c_text":     []byte("long text"),
		"c_double":   float64(1.5),
		"c_decimal":  []byte("12.34"),
		"c_datetime": time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC),
		"c_bool":     int64(1),
		"c_blob":     []byte{0x00, 0x01, 0xff},
	}

	names := make([]string, 0, len(paths))
	for name := range paths {
		names = append(names, name)
	}
	sort.Strings(names)

	defer sess.SetPreparedStatementCache(false)
	for _, cache := range []bool{false, true} {
		sess.SetPreparedStatementCache(cache)
		for _, name := range names {
			label := fmt.Sprintf("%s (statement cache %v)", name, cache)
			out, err := paths[name]()
			s.Require().NoError(err, label)
			s.Require().Len(out, 1, label)

			for _, column := range mapValueTypesColumns {
				want := expected[column]
				got := out[0][column]
				s.IsType(want, got, "%s: %s", label, column)
				if wantTime, ok := want.(time.Time); ok {
					gotTime, _ := got.(time.Time)
					s.True(sameWallClock(wantTime, gotTime), "%s: %s = %v", label, column, got)
					continue
				}
				s.Equal(want, got, "%s: %s", label, column)
			}
		}
	}

	// A typed map value scans through database/sql conversion instead.
	var typed []map[string]string
	err := sess.SQL().Select(columnsAsInterfaces()...).From(mapValueTypesTable).Iterator().All(&typed)
	s.Require().NoError(err)
	s.Require().Len(typed, 1)
	s.Equal("name", typed[0]["c_varchar"])
	s.Equal("12.34", typed[0]["c_decimal"])
	s.Equal("7", typed[0]["c_int"])
}

// sameWallClock compares the date and clock reading of two times. DATETIME
// has no zone; the connection's loc option decides the zone of the result.
func sameWallClock(a, b time.Time) bool {
	ay, am, ad := a.Date()
	by, bm, bd := b.Date()
	return ay == by && am == bm && ad == bd &&
		a.Hour() == b.Hour() && a.Minute() == b.Minute() && a.Second() == b.Second()
}

func columnsAsInterfaces() []interface{} {
	cols := make([]interface{}, len(mapValueTypesColumns))
	for i := range mapValueTypesColumns {
		cols[i] = mapValueTypesColumns[i]
	}
	return cols
}
