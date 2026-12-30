package sqladapter

import (
	"bytes"
	"fmt"
	"math/rand"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// The invariant: for every text, ReplaceWithDollarSign gives what it gave
// before quotes were tracked, except that a single '?' inside a quoted
// string is kept as '?' when the text is unambiguous in every dialect (no
// dialect-specific construct, every quote closed). The tests compare against
// the old function applied to the text with exactly those '?' protected.

// replaceWithDollarSignMaster is ReplaceWithDollarSign as it was before quotes
// were tracked.
func replaceWithDollarSignMaster(buf []byte) []byte {
	z := bytes.Count(buf, []byte{'?'})
	out := make([]byte, 0, len(buf)+z*3)

	var i, k = 0, 1
	for i < len(buf) {
		if buf[i] == '?' {
			out = append(out, buf[:i]...)
			buf = buf[i+1:]
			i = 0

			if len(buf) > 0 && buf[0] == '?' {
				out = append(out, '?')
				buf = buf[1:]
				continue
			}

			out = append(out, '$')
			out = append(out, []byte(strconv.Itoa(k))...)
			k = k + 1
			continue
		}
		i = i + 1
	}

	return append(out, buf...)
}

// sentinel stands for a protected '?'. Tracked texts are ASCII, so it does not
// occur in them.
const sentinel = "\xff"

var (
	quotedString = regexp.MustCompile(`'[^']*'|"[^"]*"`)
	questionRun  = regexp.MustCompile(`\?+`)
)

// oracleTracked reports whether text has no dialect-specific construct and
// every quote in it is closed. It is written independently of the scanner.
func oracleTracked(text string) bool {
	for i := 0; i < len(text); i++ {
		if text[i] >= 0x80 {
			return false
		}
		if text[i] == '$' && (i+1 == len(text) || text[i+1] < '0' || text[i+1] > '9') {
			return false
		}
	}
	if strings.ContainsAny(text, "\\`#[]\r") {
		return false
	}
	for _, s := range []string{"--", "/*", "//"} {
		if strings.Contains(text, s) {
			return false
		}
	}
	return !strings.ContainsAny(quotedString.ReplaceAllString(text, ""), `'"`)
}

// protectSingleQuoted replaces the '?' that the old rewriter read as a
// placeholder inside quoted strings (the last one of a run of odd length; the
// others form "??" pairs) with the sentinel.
func protectSingleQuoted(text string) string {
	if !oracleTracked(text) {
		return text
	}
	return quotedString.ReplaceAllStringFunc(text, func(q string) string {
		return questionRun.ReplaceAllStringFunc(q, func(run string) string {
			if len(run)%2 == 1 {
				return run[:len(run)-1] + sentinel
			}
			return run
		})
	})
}

func replaceWithDollarSignOracle(text string) string {
	out := replaceWithDollarSignMaster([]byte(protectSingleQuoted(text)))
	return strings.ReplaceAll(string(out), sentinel, "?")
}

// placeholderSamples hold the reported case and every reviewer probe.
var placeholderSamples = []string{
	`SELECT * FROM t WHERE name LIKE '%?%' AND id = ?`,
	`SELECT ? FROM t WHERE a = 'it''s ?' AND b = ?`,
	`SELECT "col?" FROM t WHERE a = ?`,
	"SELECT `col?` FROM t WHERE a = ?",
	`SELECT data ?? 'key?' FROM t WHERE id = ?`,
	`SELECT ? FROM t WHERE a = 'x`,
	`SELECT '??' AS marker, ? AS value`,
	`SELECT '???' AS marker, "?" AS name, ? AS value`,
	"SELECT 1 OPERATOR(public.`) ? OPERATOR(public.`) 3",
	`SELECT E'it\'s' AS label WHERE 2 = ? AND 'x' = 'x'`,
	`SELECT ? FROM t WHERE a = 'it\'s' AND b = ?`,
	"SELECT 1 WHERE 1 = 1 --comment isn't SQL\n AND 2 = ? AND 'x' = 'x'",
	"SELECT ? -- why ?\nFROM t WHERE a = ?",
	"SELECT 1 -- comment\rWHERE 2 = ? AND 'x' = 'x'",
	`SELECT ? /* why ? */ FROM t WHERE a = '?'`,
	`SELECT /* a /* it's */ */ 1 WHERE a = ? AND 'x' = 'x'`,
	"SELECT 1 # comment isn't SQL\n WHERE a = ? AND 'x' = 'x'",
	"SELECT 1 // comment isn't ql\n WHERE a = ? AND \"x\" = \"x\"",
	`SELECT $$it's$$ AS label WHERE a = ? AND 'x' = 'x'`,
	`SELECT $$?? it's$$ AS label WHERE 2 = ? AND 'x' = 'x'`,
	`SELECT $tag$it's$tag$ AS label WHERE a = ? AND 'x' = 'x'`,
	`SELECT $é$ it's $é$ AS label WHERE 2 = ? AND 'x' = 'x'`,
	`SELECT 1 AS [O'Brien] WHERE 2 = ? AND 'x' = 'x'`,
	`SELECT 1 AS [a-- b] WHERE 2 = ? AND 'x' = 'x'`,
	`SELECT a[?] FROM t WHERE b = '?' AND c = ?`,
	`SELECT 'é?' FROM t WHERE c = ?`,
	`SELECT a$b FROM t WHERE c = '?' AND d = ?`,
}

func TestReplaceWithDollarSignSkipsQuotedText(t *testing.T) {
	tests := []struct {
		in  string
		out string
	}{
		{
			`SELECT * FROM t WHERE name LIKE '%?%' AND id = ?`,
			`SELECT * FROM t WHERE name LIKE '%?%' AND id = $1`,
		},
		{
			`SELECT ? FROM t WHERE a = 'it''s ?' AND b = ?`,
			`SELECT $1 FROM t WHERE a = 'it''s ?' AND b = $2`,
		},
		{
			`SELECT "col?" FROM t WHERE a = ?`,
			`SELECT "col?" FROM t WHERE a = $1`,
		},
		{
			// "??" is still a literal '?', inside quotes too.
			`SELECT '??' AS marker, ? AS value`,
			`SELECT '?' AS marker, $1 AS value`,
		},
		{
			`SELECT '???' AS marker, ? AS value`,
			`SELECT '??' AS marker, $1 AS value`,
		},
		{
			`SELECT data ?? 'key?' FROM t WHERE id = ?`,
			`SELECT data ? 'key?' FROM t WHERE id = $1`,
		},
		{
			// A backtick makes the text dialect-specific.
			"SELECT 1 OPERATOR(public.`) ? OPERATOR(public.`) 3",
			"SELECT 1 OPERATOR(public.`) $1 OPERATOR(public.`) 3",
		},
		{
			// An unclosed quote too.
			`SELECT ? FROM t WHERE a = 'x?`,
			`SELECT $1 FROM t WHERE a = 'x$2`,
		},
	}

	for i, test := range tests {
		t.Run(fmt.Sprintf("Case_%03d", i), func(t *testing.T) {
			assert.Equal(t, test.out, string(ReplaceWithDollarSign([]byte(test.in))))
		})
	}
}

func TestReplaceWithDollarSignMatchesOracleOnSamples(t *testing.T) {
	for _, in := range placeholderSamples {
		assert.Equal(t, replaceWithDollarSignOracle(in), string(ReplaceWithDollarSign([]byte(in))), "input %q", in)
	}
}

var (
	// fullAlphabet is weighted toward bytes that matter for quoting.
	fullAlphabet = []string{
		"?", "?", "?", "?", "'", "'", "'", `"`, `"`, `"`, "`", "[", "]", "-", "-", "/", "/", "*",
		"#", "$", `\`, "\r", "\n", "E", "e", "0", "1", "9", "a", "x", " ", " ", "é",
	}
	// plainAlphabet keeps most texts free of fall-back constructs, so the
	// quote tracking path runs often.
	plainAlphabet = []string{"?", "?", "?", "'", "'", `"`, " ", "a", "1", "$1", "-", "/", "*", "\n", "=", "E"}
)

func randomText(r *rand.Rand, alphabet []string) string {
	var b strings.Builder
	for n := r.Intn(25); n > 0; n-- {
		b.WriteString(alphabet[r.Intn(len(alphabet))])
	}
	return b.String()
}

func TestReplaceWithDollarSignMatchesOracleOnGeneratedText(t *testing.T) {
	r := rand.New(rand.NewSource(74))
	tracked := 0
	for i := 0; i < 200000; i++ {
		alphabet := fullAlphabet
		if i%2 == 1 {
			alphabet = plainAlphabet
		}
		in := randomText(r, alphabet)
		if oracleTracked(in) && strings.ContainsAny(in, `'"`) {
			tracked++
		}
		want := replaceWithDollarSignOracle(in)
		if got := string(ReplaceWithDollarSign([]byte(in))); got != want {
			t.Fatalf("input %q: got %q, want %q", in, got, want)
		}
	}
	assert.Greater(t, tracked, 20000, "too few generated texts exercise quote tracking")
}

func FuzzReplaceWithDollarSign(f *testing.F) {
	for _, s := range placeholderSamples {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, in string) {
		if strings.Contains(in, sentinel) {
			t.Skip()
		}
		want := replaceWithDollarSignOracle(in)
		if got := string(ReplaceWithDollarSign([]byte(in))); got != want {
			t.Fatalf("input %q: got %q, want %q", in, got, want)
		}
	})
}

func BenchmarkReplaceWithDollarSign(b *testing.B) {
	plain := []byte(`SELECT "id", "name", "email" FROM "users" WHERE ("id" = ? AND "name" = ? AND "email" IN (?, ?, ?)) ORDER BY "id" LIMIT ? OFFSET ?`)
	b.Run("Plain", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = ReplaceWithDollarSign(plain)
		}
	})

	long := []byte(strings.Repeat(`"col" = ? AND `, 200) + `true`)
	b.Run("Long", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = ReplaceWithDollarSign(long)
		}
	})
}
