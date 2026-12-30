package sqlbuilder

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSelectBuildError(t *testing.T) {
	b := &sqlBuilder{t: newTemplateWithUtils(&testTemplate)}

	sel := b.Select(struct{ X int }{1}).From("items").(*selector)

	_, buildErr := sel.build()
	require.Error(t, buildErr)

	t.Run("Compile returns the build error", func(t *testing.T) {
		var (
			s   string
			err error
		)
		require.NotPanics(t, func() {
			s, err = sel.Compile()
		})
		assert.Equal(t, buildErr, err)
		assert.Empty(t, s)
	})

	t.Run("Arguments returns nil", func(t *testing.T) {
		var args []interface{}
		require.NotPanics(t, func() {
			args = sel.Arguments()
		})
		assert.Nil(t, args)
	})

	t.Run("String panics with the build error", func(t *testing.T) {
		assert.PanicsWithValue(t, buildErr.Error(), func() {
			_ = sel.String()
		})
	})
}
