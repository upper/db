package sqlbuilder

import (
	"fmt"
	"math/rand"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	db "github.com/upper/db/v4"
)

func TestPrepareForDisplay(t *testing.T) {
	samples := []struct {
		In  string
		Out string
	}{
		// Whitespace normalization
		{
			In:  "12345",
			Out: "12345",
		},
		{
			In:  "\r\n\t12345",
			Out: "12345",
		},
		{
			In:  "12345\r\n\t",
			Out: "12345",
		},
		{
			In:  "\r\n\t1\r2\n3\t4\r5\r\n\t",
			Out: "1 2 3 4 5",
		},
		{
			In:  "\r\n    \t  1\r 2\n 3\t 4\r    5\r    \n\t",
			Out: "1 2 3 4 5",
		},
		{
			In:  "\r\n    \t  11\r 22\n 33\t    44 \r      55",
			Out: "11 22 33 44 55",
		},
		{
			In:  "11\r    22\n 33\t       44 \r      55",
			Out: "11 22 33 44 55",
		},
		{
			In:  "1  2  3 4 5",
			Out: "1 2 3 4 5",
		},

		// Placeholder numbering
		{
			In:  "?",
			Out: "$1",
		},
		{
			In:  "? ?",
			Out: "$1 $2",
		},
		{
			In:  "?  ?    ?",
			Out: "$1 $2 $3",
		},
		{
			In:  " ?  ?    ?        ",
			Out: "$1 $2 $3",
		},
		{
			In:  "???",
			Out: "$1$2$3",
		},
	}

	for i, sample := range samples {
		t.Run(fmt.Sprintf("sample %d", i), func(t *testing.T) {
			display := prepareQueryForDisplay(sample.In)

			assert.Equal(t, sample.Out, display)
		})
	}
}

func TestPlaceholderSimple(t *testing.T) {
	{
		ret, _ := Preprocess("?", []interface{}{1})
		assert.Equal(t, "?", ret)
	}
	{
		ret, _ := Preprocess("?", nil)
		assert.Equal(t, "?", ret)
	}
}

func TestPlaceholderMany(t *testing.T) {
	{
		ret, _ := Preprocess("?, ?, ?", []interface{}{1, 2, 3})
		assert.Equal(t, "?, ?, ?", ret)
	}
}

func TestPlaceholderArray(t *testing.T) {
	{
		ret, _ := Preprocess("?, ?, ?", []interface{}{1, 2, []interface{}{3, 4, 5}})
		assert.Equal(t, "?, ?, (?, ?, ?)", ret)
	}

	{
		ret, _ := Preprocess("?, ?, ?", []interface{}{[]interface{}{1, 2, 3}, 4, 5})
		assert.Equal(t, "(?, ?, ?), ?, ?", ret)
	}

	{
		ret, _ := Preprocess("?, ?, ?", []interface{}{1, []interface{}{2, 3, 4}, 5})
		assert.Equal(t, "?, (?, ?, ?), ?", ret)
	}

	{
		ret, _ := Preprocess("???", []interface{}{1, []interface{}{2, 3, 4}, 5})
		assert.Equal(t, "?(?, ?, ?)?", ret)
	}

	{
		ret, _ := Preprocess("??", []interface{}{[]interface{}{1, 2, 3}, []interface{}{}, []interface{}{4, 5}, []interface{}{}})
		assert.Equal(t, "(?, ?, ?)(NULL)", ret)
	}
}

func TestPlaceholderArguments(t *testing.T) {
	{
		_, args := Preprocess("?, ?, ?", []interface{}{1, 2, []interface{}{3, 4, 5}})
		assert.Equal(t, []interface{}{1, 2, 3, 4, 5}, args)
	}

	{
		_, args := Preprocess("?, ?, ?", []interface{}{1, []interface{}{2, 3, 4}, 5})
		assert.Equal(t, []interface{}{1, 2, 3, 4, 5}, args)
	}

	{
		_, args := Preprocess("?, ?, ?", []interface{}{[]interface{}{1, 2, 3}, 4, 5})
		assert.Equal(t, []interface{}{1, 2, 3, 4, 5}, args)
	}

	{
		_, args := Preprocess("?, ?", []interface{}{[]interface{}{1, 2, 3}, []interface{}{4, 5}})
		assert.Equal(t, []interface{}{1, 2, 3, 4, 5}, args)
	}
}

func TestPlaceholderReplace(t *testing.T) {
	{
		ret, args := Preprocess("?, ?, ?", []interface{}{1, db.Raw("foo"), 3})
		assert.Equal(t, "?, foo, ?", ret)
		assert.Equal(t, []interface{}{1, 3}, args)
	}
}

// The invariant for expansion and display: for every text the result equals
// what it was before quotes were tracked, except that a '?' inside a quoted
// string is not a placeholder when the text is unambiguous in every dialect
// (no dialect-specific construct, every quote closed). Neither function ever
// had the "??" escape of ReplaceWithDollarSign: on master each '?' of "??" is
// a placeholder of its own, and that is unchanged outside quoted strings.
// Inside a quoted string every '?' is literal, so "??" there is two literal
// question marks.

// expandQueryMaster is expandQuery as it was before quotes were tracked.
func expandQueryMaster(in []byte, inArgs []interface{}) ([]byte, []interface{}) {
	out := make([]byte, 0, len(in))
	outArgs := make([]interface{}, 0, len(inArgs))

	i := 0
	for i < len(in) && len(inArgs) > 0 {
		if in[i] == '?' {
			out = append(out, in[:i]...)
			in = in[i+1:]
			i = 0

			replace, replaceArgs := expandArgument(inArgs[0])
			inArgs = inArgs[1:]

			if len(replace) > 0 {
				replace, replaceArgs = expandQueryMaster(replace, replaceArgs)
				out = append(out, replace...)
			} else {
				out = append(out, '?')
			}

			outArgs = append(outArgs, replaceArgs...)
			continue
		}
		i = i + 1
	}

	if len(out) < 1 {
		return in, inArgs
	}

	out = append(out, in...)
	outArgs = append(outArgs, inArgs...)
	return out, outArgs
}

// prepareQueryForDisplayMaster is prepareQueryForDisplay as it was before
// quotes were tracked.
func prepareQueryForDisplayMaster(in string) string {
	out := make([]byte, 0, len(in))

	offset := 0
	whitespace := true
	placeholders := 1

	for i := 0; i < len(in); i++ {
		if in[i] == ' ' || in[i] == '\r' || in[i] == '\n' || in[i] == '\t' {
			if whitespace {
				offset = i
			} else {
				whitespace = true
				out = append(out, in[offset:i]...)
				offset = i
			}
			continue
		}
		if whitespace {
			whitespace = false
			if len(out) > 0 {
				out = append(out, ' ')
			}
			offset = i
		}
		if in[i] == '?' {
			out = append(out, in[offset:i]...)
			offset = i + 1

			out = append(out, '$')
			out = append(out, strconv.Itoa(placeholders)...)
			placeholders++
		}
	}
	if !whitespace {
		out = append(out, in[offset:]...)
	}
	return string(out)
}

// sentinel stands for a protected '?'. Tracked texts are ASCII, so it does not
// occur in them.
const sentinel = "\xff"

var quotedString = regexp.MustCompile(`'[^']*'|"[^"]*"`)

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

// protectQuoted replaces every '?' inside quoted strings with the sentinel.
func protectQuoted(text string) string {
	if !oracleTracked(text) {
		return text
	}
	return quotedString.ReplaceAllStringFunc(text, func(q string) string {
		return strings.ReplaceAll(q, "?", sentinel)
	})
}

func expandQueryOracle(text string, args []interface{}) (string, []interface{}) {
	out, outArgs := expandQueryMaster([]byte(protectQuoted(text)), args)
	return strings.ReplaceAll(string(out), sentinel, "?"), outArgs
}

func prepareQueryForDisplayOracle(text string) string {
	return strings.ReplaceAll(prepareQueryForDisplayMaster(protectQuoted(text)), sentinel, "?")
}

func oracleArgs() []interface{} {
	args := make([]interface{}, 0, 40)
	for i := 0; i < 10; i++ {
		args = append(args, i, []interface{}{i, i + 1}, []interface{}{}, "s")
	}
	return args
}

// checkAgainstOracle compares expansion and display of text with their
// oracles.
func checkAgainstOracle(t *testing.T, text string) {
	t.Helper()
	wantQuery, wantArgs := expandQueryOracle(text, oracleArgs())
	gotQuery, gotArgs := Preprocess(text, oracleArgs())
	if gotQuery != wantQuery || !assert.ObjectsAreEqual(wantArgs, gotArgs) {
		t.Fatalf("Preprocess(%q): got %q %v, want %q %v", text, gotQuery, gotArgs, wantQuery, wantArgs)
	}
	if got, want := prepareQueryForDisplay(text), prepareQueryForDisplayOracle(text); got != want {
		t.Fatalf("prepareQueryForDisplay(%q): got %q, want %q", text, got, want)
	}
}

// placeholderSamples hold the reported case and every reviewer probe.
var placeholderSamples = []string{
	"name LIKE '%?%' AND id IN ?",
	"a = 'it''s ?' AND \"b?\" = ? AND c IN ?",
	"SELECT '??' AS marker, ? AS value",
	"SELECT 1 OPERATOR(public.`) ? OPERATOR(public.`) 3",
	"SELECT `c?` FROM t WHERE a IN ?",
	"SELECT 1 WHERE 1 = 1 --comment isn't SQL\n AND 2 IN ? AND 'x' = 'x'",
	"SELECT 1 -- comment\rWHERE 2 IN ? AND 'x' = 'x'",
	"SELECT 1 WHERE a = 'it\\'s' AND 2 IN ? AND 'x' = 'x'",
	"SELECT E'it\\'s' AS label WHERE 2 = ? AND 'x' = 'x'",
	"SELECT 1 # comment isn't SQL\n WHERE 2 IN ? AND 'x' = 'x'",
	"SELECT 1 // comment isn't ql\n WHERE 2 IN ? AND \"x\" = \"x\"",
	"SELECT 1 AS [O'Brien] WHERE 2 IN ? AND 'x' = 'x'",
	"SELECT 1 AS [a-- b] WHERE 2 IN ? AND 'x' = 'x'",
	"SELECT $é$ it's $é$ AS label WHERE 2 IN ? AND 'x' = 'x'",
	"SELECT $$?? it's$$ AS label WHERE 2 IN ? AND 'x' = 'x'",
	"SELECT /* ? it's */ 1 WHERE 2 IN ? AND 'x' = 'x'",
	"SELECT 1 WHERE a = '?' -- ?\n AND 2 IN ?",
	"SELECT ? FROM t WHERE a = 'x?",
}

func TestPlaceholderInsideQuotes(t *testing.T) {
	{
		ret, args := Preprocess("name LIKE '%?%' AND id IN ?", []interface{}{[]interface{}{1, 2}})
		assert.Equal(t, "name LIKE '%?%' AND id IN (?, ?)", ret)
		assert.Equal(t, []interface{}{1, 2}, args)
	}
	{
		ret, args := Preprocess("a = 'it''s ?' AND \"b?\" = ? AND c IN ?", []interface{}{1, []interface{}{2, 3}})
		assert.Equal(t, "a = 'it''s ?' AND \"b?\" = ? AND c IN (?, ?)", ret)
		assert.Equal(t, []interface{}{1, 2, 3}, args)
	}
	{
		ret, args := Preprocess("a = ? AND b = '?'", []interface{}{db.Raw("NOW()")})
		assert.Equal(t, "a = NOW() AND b = '?'", ret)
		assert.Equal(t, []interface{}{}, args)
	}
	{
		// A backtick makes the text dialect-specific: every '?' is a
		// placeholder, as before.
		ret, args := Preprocess("SELECT `c?` FROM t WHERE a IN ?", []interface{}{[]interface{}{1, 2}, 3})
		assert.Equal(t, "SELECT `c(?, ?)` FROM t WHERE a IN ?", ret)
		assert.Equal(t, []interface{}{1, 2, 3}, args)
	}
}

func TestPrepareForDisplayInsideQuotes(t *testing.T) {
	assert.Equal(t,
		"SELECT * FROM t WHERE name LIKE '%?%' AND id = $1",
		prepareQueryForDisplay("SELECT * FROM t\n\tWHERE name LIKE '%?%' AND id = ?"),
	)
}

func TestPlaceholderMatchesOracleOnSamples(t *testing.T) {
	for _, text := range placeholderSamples {
		checkAgainstOracle(t, text)
	}
	// The reviewer probe: the slice is expanded after the comment.
	ret, args := Preprocess(placeholderSamples[5], []interface{}{[]interface{}{2, 3}})
	assert.Contains(t, ret, "2 IN (?, ?)")
	assert.Equal(t, []interface{}{2, 3}, args)
}

var (
	// fullAlphabet is weighted toward bytes that matter for quoting.
	fullAlphabet = []string{
		"?", "?", "?", "?", "'", "'", "'", `"`, `"`, `"`, "`", "[", "]", "-", "-", "/", "/", "*",
		"#", "$", `\`, "\r", "\n", "E", "e", "0", "1", "9", "a", "x", " ", " ", "é", "\t",
	}
	// plainAlphabet keeps most texts free of fall-back constructs, so the
	// quote tracking path runs often.
	plainAlphabet = []string{"?", "?", "?", "'", "'", `"`, " ", "a", "1", "$1", "-", "/", "*", "\n", "=", "E", "\t"}
)

func randomText(r *rand.Rand, alphabet []string) string {
	var b strings.Builder
	for n := r.Intn(25); n > 0; n-- {
		b.WriteString(alphabet[r.Intn(len(alphabet))])
	}
	return b.String()
}

func TestPlaceholderMatchesOracleOnGeneratedText(t *testing.T) {
	r := rand.New(rand.NewSource(74))
	tracked := 0
	for i := 0; i < 200000; i++ {
		alphabet := fullAlphabet
		if i%2 == 1 {
			alphabet = plainAlphabet
		}
		text := randomText(r, alphabet)
		if oracleTracked(text) && strings.ContainsAny(text, `'"`) {
			tracked++
		}
		checkAgainstOracle(t, text)
	}
	assert.Greater(t, tracked, 20000, "too few generated texts exercise quote tracking")
}

func FuzzPreprocess(f *testing.F) {
	for _, s := range placeholderSamples {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, text string) {
		if strings.Contains(text, sentinel) {
			t.Skip()
		}
		wantQuery, wantArgs := expandQueryOracle(text, oracleArgs())
		gotQuery, gotArgs := Preprocess(text, oracleArgs())
		if gotQuery != wantQuery || !assert.ObjectsAreEqual(wantArgs, gotArgs) {
			t.Fatalf("Preprocess(%q): got %q %v, want %q %v", text, gotQuery, gotArgs, wantQuery, wantArgs)
		}
	})
}

func FuzzPrepareQueryForDisplay(f *testing.F) {
	for _, s := range placeholderSamples {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, text string) {
		if strings.Contains(text, sentinel) {
			t.Skip()
		}
		if got, want := prepareQueryForDisplay(text), prepareQueryForDisplayOracle(text); got != want {
			t.Fatalf("prepareQueryForDisplay(%q): got %q, want %q", text, got, want)
		}
	})
}

func BenchmarkPreprocess(b *testing.B) {
	query := `SELECT "id", "name", "email" FROM "users" WHERE ("id" = ? AND "name" = ? AND "email" IN ?) ORDER BY "id" LIMIT ? OFFSET ?`
	args := []interface{}{1, "name", []interface{}{"a", "b", "c"}, 10, 20}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = Preprocess(query, args)
	}
}
