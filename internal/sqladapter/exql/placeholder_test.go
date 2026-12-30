package exql

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

type scanResult struct {
	index  int
	quoted bool
}

func scanAll(text string) []scanResult {
	var s PlaceholderScanner
	var res []scanResult
	buf := []byte(text)
	offset := 0
	for {
		i, quoted := s.Next(buf[offset:])
		if i < 0 {
			return res
		}
		res = append(res, scanResult{offset + i, quoted})
		offset += i + 1
	}
}

func TestPlaceholderScanner(t *testing.T) {
	tests := []struct {
		in  string
		out []scanResult
	}{
		{``, nil},
		{`a = ?`, []scanResult{{4, false}}},
		{`'?' ?`, []scanResult{{1, true}, {4, false}}},
		{`'a''?' ?`, []scanResult{{4, true}, {7, false}}},
		{`"?" ?`, []scanResult{{1, true}, {4, false}}},
		{`"'?" ?`, []scanResult{{2, true}, {5, false}}},
		{`'??' ?`, []scanResult{{1, true}, {2, true}, {5, false}}},
		{`$1 '?' ?`, []scanResult{{4, true}, {7, false}}},
		{"'?'\n?", []scanResult{{1, true}, {4, false}}},
		{`'?' a - 1 / 2 * 3 ?`, []scanResult{{1, true}, {18, false}}},

		// Unclosed quotes and dialect-specific constructs: no '?' is quoted.
		{`'?' '`, []scanResult{{1, false}}},
		{`'?' "`, []scanResult{{1, false}}},
		{"'?' `", []scanResult{{1, false}}},
		{`'?' \`, []scanResult{{1, false}}},
		{`'?' #`, []scanResult{{1, false}}},
		{`'?' [`, []scanResult{{1, false}}},
		{`'?' ]`, []scanResult{{1, false}}},
		{"'?' \r", []scanResult{{1, false}}},
		{"'?' é", []scanResult{{1, false}}},
		{`'?' $a`, []scanResult{{1, false}}},
		{`'?' $`, []scanResult{{1, false}}},
		{`'?' --`, []scanResult{{1, false}}},
		{`'?' /*`, []scanResult{{1, false}}},
		{`'?' //`, []scanResult{{1, false}}},
		{`'--?'`, []scanResult{{3, false}}},
	}
	for _, test := range tests {
		assert.Equal(t, test.out, scanAll(test.in), "input %q", test.in)
	}
}
