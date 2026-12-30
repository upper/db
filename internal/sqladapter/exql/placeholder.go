package exql

import "bytes"

// PlaceholderScanner finds each '?' in SQL text and tells whether it is inside
// a simple quoted string. Use one scanner per SQL text: call Next on the whole
// text first, then on the rest of the text after the returned index. The
// caller may drop more '?' bytes from the start of the rest before the next
// call.
//
// Quoting rules differ between the SQL dialects upper/db supports
// (PostgreSQL, CockroachDB, SQLite, MySQL, SQL Server and ql), and the scanner
// does not know which one it serves. It reports a '?' as quoted only when the
// text means the same in all of them:
//
//   - The text has none of these, which can make a quote character something
//     other than a plain string or identifier delimiter in some dialect: a
//     backslash, a backtick, '#', '[', ']', a carriage return, a non-ASCII
//     byte, '$' not followed by a digit, "--", "/*" or "//".
//   - Every single and double quote in the text is closed. A doubled quote is
//     read as two adjacent quoted strings, which gives the same result.
//
// Otherwise no '?' is reported as quoted, which is how every '?' was read
// before quotes were tracked. The scanner checks these conditions only when
// it meets a '?' inside quotes, so text without one costs a single pass.
type PlaceholderScanner struct {
	text      []byte
	started   bool
	checked   bool
	untracked bool
	open      byte
}

// Next returns the index of the first '?' in buf, or -1 if there is none, and
// whether that '?' is inside a quoted string.
func (s *PlaceholderScanner) Next(buf []byte) (int, bool) {
	if !s.started {
		s.started = true
		s.text = buf
	}
	if s.untracked {
		return bytes.IndexByte(buf, '?'), false
	}
	for i, c := range buf {
		switch c {
		case '?':
			if s.open == 0 {
				return i, false
			}
			if !s.checked {
				s.checked = true
				if !quotesAreUnambiguous(s.text) {
					s.untracked = true
					return i, false
				}
			}
			return i, true
		case '\'', '"':
			if s.open == 0 {
				s.open = c
			} else if s.open == c {
				s.open = 0
			}
		}
	}
	return -1, false
}

// quotesAreUnambiguous reports whether buf has none of the dialect-specific
// constructs and every quote in it is closed.
func quotesAreUnambiguous(buf []byte) bool {
	var open byte
	for i, c := range buf {
		if !quoteScanStop[c] {
			continue
		}
		switch c {
		case '\'', '"':
			if open == 0 {
				open = c
			} else if open == c {
				open = 0
			}
		case '$':
			if i+1 >= len(buf) || buf[i+1] < '0' || buf[i+1] > '9' {
				return false
			}
		case '-':
			if i+1 < len(buf) && buf[i+1] == '-' {
				return false
			}
		case '/':
			if i+1 < len(buf) && (buf[i+1] == '*' || buf[i+1] == '/') {
				return false
			}
		default:
			return false
		}
	}
	return open == 0
}

// quoteScanStop marks the bytes quotesAreUnambiguous must look at.
var quoteScanStop = func() (t [256]bool) {
	for _, c := range []byte("'\"\\`#[]\r$-/") {
		t[c] = true
	}
	for c := 0x80; c < 0x100; c++ {
		t[c] = true
	}
	return t
}()
