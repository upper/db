package sqlbuilder

import (
	"reflect"
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// These tests pin how struct fields map to columns on writes (Map) and on
// reads (the Names map that scanning uses). They describe current behaviour,
// including known limitations; they do not describe a design goal.

type mappingProfile struct {
	Name  string `db:"name"`
	Bio   string `db:"bio"`
	Notes string // no db tag: ignored
}

type mappingAuthor struct {
	ID int64 `db:"id"`
}

func mappedColumns(t *testing.T, item interface{}) map[string]interface{} {
	t.Helper()
	columns, values, err := Map(item, nil)
	require.NoError(t, err)
	require.Len(t, values, len(columns))
	mapped := make(map[string]interface{}, len(columns))
	for i, column := range columns {
		mapped[column] = values[i]
	}
	return mapped
}

func scannedColumns(item interface{}) []string {
	names := make([]string, 0)
	for name := range Mapper.TypeMap(reflect.TypeOf(item)).Names {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func TestMapUntaggedNamedStructFieldIsFlattened(t *testing.T) {
	type record struct {
		ID      int64          `db:"id"`
		Note    string         // no db tag: ignored
		Profile mappingProfile // no db tag: its tagged fields are columns
	}
	type inlineRecord struct {
		ID      int64          `db:"id"`
		Profile mappingProfile `db:",inline"`
	}

	// Note, Profile itself and Profile's untagged Notes field are not columns.
	rec := record{ID: 1, Note: "ignored", Profile: mappingProfile{Name: "Ann", Bio: "writer", Notes: "ignored"}}
	expected := map[string]interface{}{"id": int64(1), "name": "Ann", "bio": "writer"}

	assert.Equal(t, expected, mappedColumns(t, rec))
	assert.Equal(t, expected, mappedColumns(t, &rec))
	assert.Equal(t, []string{"bio", "id", "name"}, scannedColumns(rec))

	// Same columns as the documented `db:",inline"` option.
	inline := inlineRecord{ID: 1, Profile: rec.Profile}
	assert.Equal(t, mappedColumns(t, inline), mappedColumns(t, rec))
	assert.Equal(t, scannedColumns(inline), scannedColumns(rec))
}

func TestMapUntaggedNamedStructFieldIsFlattenedRecursively(t *testing.T) {
	type contact struct {
		Code string `db:"code"`
	}
	type profile struct {
		Name    string  `db:"name"`
		Contact contact // no db tag: flattened in turn
	}
	type record struct {
		ID      int64 `db:"id"`
		Profile profile
	}

	rec := record{ID: 1, Profile: profile{Name: "Ann", Contact: contact{Code: "test-code"}}}

	assert.Equal(t,
		map[string]interface{}{"id": int64(1), "name": "Ann", "code": "test-code"},
		mappedColumns(t, rec))
	assert.Equal(t, []string{"code", "id", "name"}, scannedColumns(rec))
}

func TestMapUntaggedNamedStructFieldExcludedWithDash(t *testing.T) {
	type record struct {
		ID      int64          `db:"id"`
		Profile mappingProfile `db:"-"`
	}

	rec := record{ID: 1, Profile: mappingProfile{Name: "Ann", Bio: "writer"}}

	assert.Equal(t, map[string]interface{}{"id": int64(1)}, mappedColumns(t, rec))
	assert.Equal(t, []string{"id"}, scannedColumns(rec))
}

// Known limitation: when a parent field and a field of an untagged nested
// struct map to the same column, the nested field silently wins on writes
// and on reads, with no error.
func TestMapUntaggedNamedStructFieldNameClash(t *testing.T) {
	type book struct {
		ID     int64 `db:"id"`
		Author mappingAuthor
	}

	rec := book{ID: 1, Author: mappingAuthor{ID: 99}}

	assert.Equal(t, map[string]interface{}{"id": int64(99)}, mappedColumns(t, rec))

	info, ok := Mapper.TypeMap(reflect.TypeOf(rec)).Names["id"]
	require.True(t, ok)
	assert.Equal(t, []int{1, 0}, info.Index, "the id column scans into Author.ID")
}
