package sqlbuilder

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUpdateWithoutSet(t *testing.T) {
	const message = "cannot compile UPDATE without a SET clause"
	ctx := context.Background()

	for name, upd := range map[string]*updater{
		"without where": WithTemplate(&testTemplate).Update("items").(*updater),
		"with where":    WithTemplate(&testTemplate).Update("items").Where("id", 1).(*updater),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := upd.Compile()
			require.EqualError(t, err, message)

			_, err = upd.ExecContext(ctx)
			require.EqualError(t, err, message)

			_, err = upd.PrepareContext(ctx)
			require.EqualError(t, err, message)

			require.PanicsWithValue(t, message, func() { _ = upd.String() })
			require.NotPanics(t, func() { _ = upd.Arguments() })
		})
	}

	// Calling Set later makes the same chain valid.
	valid := WithTemplate(&testTemplate).Update("items").Where("id", 1).Set("label", "a")
	require.Equal(t, `UPDATE "items" SET "label" = $1 WHERE ("id" = $2)`, valid.String())
	require.Equal(t, []interface{}{"a", 1}, valid.Arguments())
}
