package sqlbuilder

import (
	"database/sql"
	"database/sql/driver"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFetchRowRejectsInvalidDestinations(t *testing.T) {
	iter := &iterator{}
	var nilStruct *struct{}

	for _, dst := range []interface{}{nil, struct{}{}, nilStruct} {
		t.Run("invalid", func(t *testing.T) {
			require.ErrorIs(t, fetchRow(iter, dst), ErrExpectingPointer)
		})
	}
}

func TestFetchRowsRejectsInvalidDestinations(t *testing.T) {
	iter := &iterator{}
	var nilSlice *([]struct{})

	for _, test := range []struct {
		name string
		dst  interface{}
		want error
	}{
		{"nil", nil, ErrExpectingPointer},
		{"value", []struct{}{}, ErrExpectingPointer},
		{"nil pointer", nilSlice, ErrExpectingPointer},
		{"pointer to non-slice", new(struct{}), ErrExpectingSlicePointer},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.ErrorIs(t, fetchRows(iter, test.dst), test.want)
		})
	}
}

type scanSession struct{ exprDB }

func (scanSession) ConvertValue(value interface{}) interface{} {
	return &sql.NullString{}
}

type unmarshaledField string

func (f *unmarshaledField) UnmarshalDB(value interface{}) error {
	*f = unmarshaledField(value.(string))
	return nil
}

type convertedField struct{ unmarshaledField }

func (convertedField) ConvertValue(value interface{}) interface {
	sql.Scanner
	driver.Valuer
} {
	return &sql.NullInt64{}
}

func TestScanTargetPrecedence(t *testing.T) {
	session := scanSession{}

	var converted convertedField
	target := scanTarget(reflect.ValueOf(&converted).Elem(), session)
	require.IsType(t, &sql.NullInt64{}, target)

	var custom unmarshaledField
	target = scanTarget(reflect.ValueOf(&custom).Elem(), session)
	require.NoError(t, target.(sql.Scanner).Scan("custom"))
	require.Equal(t, unmarshaledField("custom"), custom)

	var plain string
	field := reflect.ValueOf(&plain).Elem()
	require.IsType(t, &sql.NullString{}, scanTarget(field, session))
	require.Same(t, &plain, scanTarget(field, nil))
}
