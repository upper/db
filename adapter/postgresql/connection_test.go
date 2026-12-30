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

package postgresql

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseURLSchemes(t *testing.T) {
	for _, scheme := range []string{"postgres", "postgresql", "PostgreSQL"} {
		t.Run(scheme, func(t *testing.T) {
			u, err := ParseURL(scheme + "://anakin:skywalker@db.example:5433/jedis?sslmode=verify-full")
			require.NoError(t, err)

			assert.Equal(t, "anakin", u.User)
			assert.Equal(t, "skywalker", u.Password)
			assert.Equal(t, "db.example:5433", u.Host)
			assert.Equal(t, "jedis", u.Database)
			assert.Equal(t, "verify-full", u.Options["sslmode"])
		})
	}
}

func TestParseURLUnknownScheme(t *testing.T) {
	for _, s := range []string{
		"mysql://anakin:skywalker@db.example:5432/jedis?sslmode=verify-full",
		"cockroachdb://anakin:skywalker@db.example:26257/jedis?sslmode=verify-full",
	} {
		_, err := ParseURL(s)
		assert.Error(t, err, s)
	}
}

func TestParseURLKeyValue(t *testing.T) {
	u, err := ParseURL("user=anakin password='sky walker' host=db.example port=5433 dbname=jedis sslmode=verify-full")
	require.NoError(t, err)

	assert.Equal(t, "anakin", u.User)
	assert.Equal(t, "sky walker", u.Password)
	assert.Equal(t, "db.example:5433", u.Host)
	assert.Equal(t, "jedis", u.Database)
	assert.Equal(t, "verify-full", u.Options["sslmode"])
}
