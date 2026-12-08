package sqlbuilder

import (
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
