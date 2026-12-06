//go:build pq
// +build pq

package cockroachdb

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestScanJSONBWithPQ(t *testing.T) {
	input := []byte(` {"key": [1, null]} `)
	var raw []byte
	require.NoError(t, ScanJSONB(&raw, input))
	require.Equal(t, input, raw)
	input[2] = 'x'
	require.Equal(t, ` {"key": [1, null]} `, string(raw))

	require.NoError(t, ScanJSONB(&raw, []byte("null")))
	require.Equal(t, "null", string(raw))
	require.Error(t, ScanJSONB(&raw, []byte("{")))
	require.Equal(t, "null", string(raw))

	require.NoError(t, ScanJSONB(&raw, nil))
	require.Nil(t, raw)

	message := json.RawMessage("{}")
	require.NoError(t, ScanJSONB(&message, []byte("null")))
	require.Equal(t, "null", string(message))
	require.NoError(t, ScanJSONB(&message, nil))
	require.Nil(t, message)

	structured := testStruct{X: 4}
	require.NoError(t, ScanJSONB(&structured, []byte(`{"z": "updated"}`)))
	require.Equal(t, testStruct{X: 4, Z: "updated"}, structured)
	require.Error(t, ScanJSONB(&structured, []byte("{")))
	require.Error(t, ScanJSONB(&structured, int64(1)))

	require.NoError(t, ScanJSONB(&structured, nil))
	require.Zero(t, structured)

	require.Error(t, ScanJSONB((*[]byte)(nil), []byte("{}")))
	require.Error(t, ScanJSONB((*[]byte)(nil), nil))
	require.Error(t, ScanJSONB(structured, nil))
}
