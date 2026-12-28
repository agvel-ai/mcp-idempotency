// Package jcs writes JSON in the canonical form of RFC 8785 (JSON
// Canonicalization Scheme), so that two encodings of the same value hash the
// same: object members sorted by UTF-16 code units, no insignificant
// whitespace, minimal string escaping and ECMAScript number formatting.
package jcs

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"
)

// Transform returns the canonical form of the JSON text in data.
func Transform(data []byte) ([]byte, error) {
	return Append(make([]byte, 0, len(data)), data)
}

// Append appends the canonical form of the JSON text in data to dst.
func Append(dst, data []byte) ([]byte, error) {
	if !json.Valid(data) {
		var v any
		if err := json.Unmarshal(data, &v); err != nil {
			return nil, err // says what is wrong with it
		}
		return nil, errors.New("jcs: invalid JSON")
	}
	w := writers.Get().(*writer)
	defer writers.Put(w)
	w.in, w.out, w.pos, w.at = data, dst, 0, 0
	w.index()
	err := w.value()
	out := w.out
	w.in, w.out = nil, nil
	clear(w.members[:w.most]) // their names are parts of data
	w.members, w.spans, w.most = w.members[:0], w.spans[:0], 0
	if err != nil {
		return nil, err
	}
	return out, nil
}

// writers keeps the slices of writers for the next one.
var writers = sync.Pool{New: func() any { return new(writer) }}

// Marshal encodes v with encoding/json and returns its canonical form.
func Marshal(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return Transform(b)
}

// writer copies valid JSON from in to out in canonical form.
type writer struct {
	in  []byte
	pos int // in in
	out []byte
	// spans are the objects and arrays of in, in the order they open. at is
	// the first that opens at pos or later.
	spans []span
	at    int
	// members holds those of the object being written, after those of the
	// objects around it. most is how many there were at once.
	members []member
	most    int
}

// span says where an object or array ends, so that it can be skipped at once.
// Without that, deep nesting would cost the square of its depth.
type span struct {
	end  int // in in, of the closing bracket
	next int // in spans, of the first that opens after it
}

type member struct {
	name      []byte // decoded
	plain     bool   // name needs no escapes
	value, at int    // pos and at of the value
}

func (w *writer) index() {
	open := -1 // the innermost one, whose end is the one around it for now
	for i := 0; i < len(w.in); i++ {
		switch w.in[i] {
		case '"':
			i = w.closing(i)
		case '{', '[':
			w.spans = append(w.spans, span{end: open})
			open = len(w.spans) - 1
		case '}', ']':
			around := w.spans[open].end
			w.spans[open] = span{end: i, next: len(w.spans)}
			open = around
		}
	}
}

// closing returns the position of the quote that ends the string at pos.
func (w *writer) closing(pos int) int {
	quote := pos // the next one, once it is past i
	for i := pos + 1; ; i += 2 {
		if quote < i {
			quote = i + bytes.IndexByte(w.in[i:], '"')
		}
		esc := bytes.IndexByte(w.in[i:quote], '\\')
		if esc < 0 {
			return quote
		}
		i += esc // and past what it escapes
	}
}

// next skips white space and returns the byte after it.
func (w *writer) next() byte {
	for {
		switch c := w.in[w.pos]; c {
		case ' ', '\t', '\r', '\n':
			w.pos++
		default:
			return c
		}
	}
}

func (w *writer) value() error {
	switch w.next() {
	case '{':
		return w.object()
	case '[':
		return w.array()
	case '"':
		w.string(w.text())
		return nil
	case 't', 'n':
		w.literal(4)
		return nil
	case 'f':
		w.literal(5)
		return nil
	default:
		return w.number()
	}
}

func (w *writer) literal(n int) {
	w.out = append(w.out, w.in[w.pos:w.pos+n]...)
	w.pos += n
}

// skip moves past a value.
func (w *writer) skip() {
	switch w.next() {
	case '{', '[':
		s := w.spans[w.at]
		w.pos, w.at = s.end+1, s.next
	case '"':
		w.pos = w.closing(w.pos) + 1
	default:
		for {
			switch w.in[w.pos] {
			case ',', '}', ' ', '\t', '\r', '\n':
				return
			}
			w.pos++
		}
	}
}

func (w *writer) array() error {
	w.pos++
	w.at++
	w.out = append(w.out, '[')
	for {
		switch w.next() {
		case ']':
			w.pos++
			w.out = append(w.out, ']')
			return nil
		case ',':
			w.pos++
			w.out = append(w.out, ',')
		}
		if err := w.value(); err != nil {
			return err
		}
	}
}

func (w *writer) object() error {
	self := w.spans[w.at]
	w.pos++
	w.at++
	first := len(w.members)
	sorted := true
	for w.next() != '}' {
		if w.in[w.pos] == ',' {
			w.pos++
			w.next()
		}
		name, plain := w.text()
		w.next()
		w.pos++ // the colon
		if n := len(w.members); n > first && compareUTF16(w.members[n-1].name, name) >= 0 {
			sorted = false
		}
		w.members = append(w.members, member{name: name, plain: plain, value: w.pos, at: w.at})
		w.skip()
	}
	w.most = max(w.most, len(w.members))
	members := w.members[first:]
	if !sorted {
		slices.SortStableFunc(members, func(a, b member) int { return compareUTF16(a.name, b.name) })
	}
	open := len(w.out)
	for i, m := range members {
		if i+1 < len(members) && bytes.Equal(m.name, members[i+1].name) {
			continue // the last one counts, as in encoding/json
		}
		w.out = append(w.out, ',')
		w.string(m.name, m.plain)
		w.out = append(w.out, ':')
		w.pos, w.at = m.value, m.at
		if err := w.value(); err != nil {
			return err
		}
	}
	if len(members) == 0 {
		w.out = append(w.out, '{')
	}
	w.out[open] = '{'
	w.out = append(w.out, '}')
	w.members = w.members[:first]
	w.pos, w.at = self.end+1, self.next
	return nil
}

// text reads a string. plain says that it can be written as it is.
func (w *writer) text() (s []byte, plain bool) {
	start := w.pos
	end := w.closing(start)
	w.pos = end + 1
	s = w.in[start+1 : end]
	if bytes.IndexByte(s, '\\') < 0 && utf8.Valid(s) {
		return s, true
	}
	var decoded string
	json.Unmarshal(w.in[start:w.pos], &decoded) // valid, as all of in is
	return []byte(decoded), false
}

func (w *writer) string(s []byte, plain bool) {
	if plain {
		w.out = append(w.out, '"')
		w.out = append(w.out, s...)
		w.out = append(w.out, '"')
		return
	}
	w.out = appendString(w.out, s)
}

func (w *writer) number() error {
	start := w.pos
	digits := true
	for ; w.pos < len(w.in); w.pos++ {
		c := w.in[w.pos]
		if c >= '0' && c <= '9' {
			continue
		}
		if c != '-' && c != '+' && c != '.' && c != 'e' && c != 'E' {
			break
		}
		digits = false
	}
	text := w.in[start:w.pos]
	if digits && len(text) <= 15 {
		w.out = append(w.out, text...) // canonical already
		return nil
	}
	f, err := strconv.ParseFloat(string(text), 64)
	if err != nil {
		return fmt.Errorf("jcs: number %q: %w", text, err)
	}
	if math.Abs(f) >= maxExact {
		// Above 2^53 a double cannot hold every integer, so two
		// different ids would round to one number. Write integers
		// there exactly instead. This departs from RFC 8785, which
		// compares them as doubles; it keeps distinct ids distinct.
		if r, ok := new(big.Rat).SetString(string(text)); ok && r.IsInt() {
			w.out = r.Num().Append(w.out, 10)
			return nil
		}
	}
	s, err := FormatNumber(f)
	w.out = append(w.out, s...)
	return err
}

// compareUTF16 orders UTF-8 strings by their UTF-16 code units, as RFC 8785
// section 3.2.3 requires. It differs from the order of their bytes only for
// characters above U+FFFF, which come before those in U+E000..U+FFFF.
func compareUTF16(a, b []byte) int {
	for i := range min(len(a), len(b)) {
		if x, y := a[i], b[i]; x != y {
			if x >= 0xEE && y >= 0xEE && (x >= 0xF0) != (y >= 0xF0) {
				return cmp.Compare(y, x)
			}
			return cmp.Compare(x, y)
		}
	}
	return cmp.Compare(len(a), len(b))
}

const hexDigits = "0123456789abcdef"

func appendString(out, s []byte) []byte {
	out = append(out, '"')
	for _, r := range string(s) {
		switch {
		case r == '"' || r == '\\':
			out = append(out, '\\', byte(r))
		case r >= 0x20:
			out = utf8.AppendRune(out, r)
		case r == '\b':
			out = append(out, `\b`...)
		case r == '\f':
			out = append(out, `\f`...)
		case r == '\n':
			out = append(out, `\n`...)
		case r == '\r':
			out = append(out, `\r`...)
		case r == '\t':
			out = append(out, `\t`...)
		default:
			out = append(out, `\u00`...)
			out = append(out, hexDigits[r>>4], hexDigits[r&0xf])
		}
	}
	return append(out, '"')
}

// maxExact is 2^53, the largest magnitude below which a float64 holds
// every integer.
const maxExact = 1 << 53

// FormatNumber writes f the way ECMAScript's Number.prototype.toString does,
// which is what RFC 8785 section 3.2.2.3 asks for.
func FormatNumber(f float64) (string, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return "", errors.New("jcs: NaN and Infinity are not valid JSON")
	}
	if f == 0 {
		return "0", nil // also covers -0
	}
	abs := math.Abs(f)
	if abs >= 1e-6 && abs < 1e21 {
		return strconv.FormatFloat(f, 'f', -1, 64), nil
	}
	// Exponent form: shortest digits, "e+" or "e-", no exponent padding.
	s := strconv.FormatFloat(f, 'e', -1, 64)
	mant, exp, _ := strings.Cut(s, "e")
	return mant + "e" + exp[:1] + strings.TrimLeft(exp[1:], "0"), nil
}
