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

package ql

import (
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// driverPath returns the database path that the ql driver reads from dsn: it
// parses dsn with net/url and joins the host and the path.
func driverPath(t *testing.T, dsn string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	require.NoError(t, err, "driver cannot parse %q", dsn)
	return u.Host + u.Path
}

func TestConnectionURLWindowsPath(t *testing.T) {
	// filepath.Abs leaves an absolute Windows path as it is. Linux does not
	// know Windows paths, so this test replaces it to see what String does
	// with a path that Abs returns on Windows.
	defer func(fn func(string) (string, error)) { absPath = fn }(absPath)
	absPath = func(p string) (string, error) { return p, nil }

	testCases := []struct {
		database string
		url      string
		want     string
	}{
		{
			database: `C:\Users\me\data.db`,
			url:      "file://C:/Users/me/data.db",
			want:     "C:/Users/me/data.db",
		},
		{
			database: `D:\my data\100%\a#b?c.db`,
			url:      "file://D:/my%20data/100%25/a%23b%3Fc.db",
			want:     "D:/my data/100%/a#b?c.db",
		},
		{
			database: `\\server\share\data.db`,
			url:      "file:////server/share/data.db",
			want:     "//server/share/data.db",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.database, func(t *testing.T) {
			c := ConnectionURL{
				Database: tc.database,
				Options:  map[string]string{"mode": "ro"},
			}
			s := c.String()
			assert.Equal(t, tc.url+"?mode=ro", s)

			assert.Equal(t, tc.want, driverPath(t, s))

			parsed, err := ParseURL(s)
			require.NoError(t, err)
			assert.Equal(t, "file", parsed.Scheme)
			assert.Equal(t, tc.want, parsed.Database)
			assert.Equal(t, map[string]string{"mode": "ro"}, parsed.Options)

			// The driver cleans the path with filepath; on Windows that
			// turns the slashes back into backslashes.
			assert.Equal(t, tc.database, strings.ReplaceAll(tc.want, "/", `\`))
		})
	}
}

func TestConnectionURLSpecialCharacters(t *testing.T) {
	// A fixed POSIX working directory keeps the relative case the same on
	// every OS.
	defer func(fn func(string) (string, error)) { absPath = fn }(absPath)
	absPath = func(p string) (string, error) { return "/work/" + p, nil }

	testCases := []struct {
		database string
		url      string
		want     string
	}{
		{
			database: "/data/my data/100%/a#b?c.db",
			url:      "file:///data/my%20data/100%25/a%23b%3Fc.db",
			want:     "/data/my data/100%/a#b?c.db",
		},
		{
			// A backslash is an ordinary file name character on POSIX.
			database: `/data/a\b.db`,
			url:      "file:///data/a%5Cb.db",
			want:     `/data/a\b.db`,
		},
		{
			database: "my data.db",
			url:      "file:///work/my%20data.db",
			want:     "/work/my data.db",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.database, func(t *testing.T) {
			s := ConnectionURL{Database: tc.database}.String()
			assert.Equal(t, tc.url, s)

			assert.Equal(t, tc.want, driverPath(t, s))

			parsed, err := ParseURL(s)
			require.NoError(t, err)
			assert.Equal(t, tc.want, parsed.Database)
		})
	}
}
