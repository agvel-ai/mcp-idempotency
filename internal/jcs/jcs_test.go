package jcs

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf16"
)

// Number cases from RFC 8785 appendix B and the ECMAScript rules it cites.
func TestFormatNumber(t *testing.T) {
	cases := []struct {
		in   float64
		want string
	}{
		{0, "0"},
		{math.Copysign(0, -1), "0"},
		{1, "1"},
		{-1, "-1"},
		{4.5, "4.5"},
		{0.002, "0.002"},
		{0.000001, "0.000001"},
		{0.0000001, "1e-7"},
		{1e21, "1e+21"},
		{999999999999999900000, "999999999999999900000"},
		{1e30, "1e+30"},
		{1.5e-7, "1.5e-7"},
		{100, "100"},
		{123456789012345680000, "123456789012345680000"},
		{9007199254740992, "9007199254740992"},
		{-9007199254740992, "-9007199254740992"},
		{math.MaxFloat64, "1.7976931348623157e+308"},
		{5e-324, "5e-324"},
		{333333333.3333333, "333333333.3333333"},
	}
	for _, c := range cases {
		got, err := formatNumber(c.in)
		if err != nil {
			t.Fatalf("%v: %v", c.in, err)
		}
		if got != c.want {
			t.Errorf("formatNumber(%v) = %q, want %q", c.in, got, c.want)
		}
	}
	if _, err := formatNumber(math.NaN()); err == nil {
		t.Error("NaN: want error")
	}
	if _, err := formatNumber(math.Inf(1)); err == nil {
		t.Error("Inf: want error")
	}
}

func TestTransform(t *testing.T) {
	cases := []struct{ in, want string }{
		{`{"b":2,"a":1}`, `{"a":1,"b":2}`},
		{` { "a" : [ 1 , 2.0 , 3e0 ] } `, `{"a":[1,2,3]}`},
		{`{"amount":100}`, `{"amount":100}`},
		{`{"amount":100.0}`, `{"amount":100}`},
		{`{"amount":1E2}`, `{"amount":100}`},
		{`"Aé€"`, `"Aé€"`},
		{`"<>&"`, `"<>&"`},
		{`" "`, "\" \""},
		{`"\b\f\n\r\t\u0001\u001f\"\\/"`, `"\b\f\n\r\t\u0001\u001f\"\\/"`},
		{`{"z":{"b":null,"a":true},"a":false}`, `{"a":false,"z":{"a":true,"b":null}}`},
		// U+10000 sorts before U+E000 in UTF-16 order but after it in UTF-8.
		{"{\"\":1,\"\U00010000\":2}", "{\"\U00010000\":2,\"\":1}"},
	}
	for _, c := range cases {
		got, err := Transform([]byte(c.in))
		if err != nil {
			t.Fatalf("%s: %v", c.in, err)
		}
		if string(got) != c.want {
			t.Errorf("Transform(%s) = %s, want %s", c.in, got, c.want)
		}
	}
}

func TestTransformRejects(t *testing.T) {
	for _, in := range []string{``, `{`, `{"a":1} {"b":2}`, `[1,]`} {
		if _, err := Transform([]byte(in)); err == nil {
			t.Errorf("Transform(%q): want error", in)
		}
	}
}

func TestStableAcrossMemberOrder(t *testing.T) {
	a, errA := Transform([]byte(`{"x": 1, "y": [1, 2], "a": "s"}`))
	b, errB := Transform([]byte(`{"a": "s", "y": [1, 2], "x": 1.0}`))
	if errA != nil || errB != nil || !bytes.Equal(a, b) {
		t.Fatalf("%s (%v) != %s (%v)", a, errA, b, errB)
	}
}

// reference does what Transform does, by way of the values. It is slow and easy
// to check.
func reference(data []byte) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("trailing data")
	}
	return refAppend(nil, v)
}

func refAppend(out []byte, v any) (_ []byte, err error) {
	switch x := v.(type) {
	case nil:
		return append(out, "null"...), nil
	case bool:
		return strconv.AppendBool(out, x), nil
	case string:
		return appendString(out, []byte(x)), nil
	case json.Number:
		f, err := x.Float64()
		if err != nil {
			return nil, err
		}
		if r, ok := new(big.Rat).SetString(string(x)); ok && r.IsInt() && math.Abs(f) >= maxExact {
			return append(out, r.Num().String()...), nil
		}
		s, err := formatNumber(f)
		return append(out, s...), err
	case []any:
		out = append(out, '[')
		for i, e := range x {
			if i > 0 {
				out = append(out, ',')
			}
			if out, err = refAppend(out, e); err != nil {
				return nil, err
			}
		}
		return append(out, ']'), nil
	case map[string]any:
		out = append(out, '{')
		for i, k := range slices.SortedFunc(maps.Keys(x), func(a, b string) int {
			return slices.Compare(utf16.Encode([]rune(a)), utf16.Encode([]rune(b)))
		}) {
			if i > 0 {
				out = append(out, ',')
			}
			out = append(appendString(out, []byte(k)), ':')
			if out, err = refAppend(out, x[k]); err != nil {
				return nil, err
			}
		}
		return append(out, '}'), nil
	}
	return nil, fmt.Errorf("unexpected type %T", v)
}

func FuzzTransform(f *testing.F) {
	for _, s := range []string{
		`{"a":1}`, `[1.5e300,"x",null]`, `{"b":{"c":[true]}}`, `0.1`, ` {"b" : 1 , "a":{"z":[ ],"y":{ }}, "b":[{"q":-0}]} `,
		`{"\u0061":1,"a":2,"\ud83d\ude00":3,"\ue000":4,"\ud800":5,"\"":6}`, "{\"\U00010000\":1,\"\ue000\":2,\"\ud7ff\":3}",
		"[\"\xff\",{\"\xfe\":1,\"\ufffd\":2}]", `[-1,12345678901234567890,1e400]`, `[[],{},[[{}]],"\\","\\\"",{"a":[{"b":{}}],"":0}]`,
		`[9007199254740993,1E2,-0.0,123456789012345,1234567890123456]`, `{"a":1`, `{} {}`, `1 `, "\"\u007f\u2028\"",
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		got, err := Transform(data)
		want, wantErr := reference(data)
		if (err == nil) != (wantErr == nil) || !bytes.Equal(got, want) {
			t.Fatalf("Transform(%q) = %q, %v, want %q, %v", data, got, err, want, wantErr)
		}
	})
}

// Skipping and sorting must not cost the square of the nesting.
func TestDeepNesting(t *testing.T) {
	const depth = 9000
	in := strings.Repeat(`{"b":`, depth) + `"` + strings.Repeat("x", 1<<20) + `"` + strings.Repeat(`,"a":0}`, depth)
	began := time.Now()
	got, err := Transform([]byte(in))
	if err != nil {
		t.Fatal(err)
	}
	if d := time.Since(began); d > time.Second {
		t.Errorf("took %v", d)
	}
	if want := strings.Repeat(`{"a":0,"b":`, depth); !strings.HasPrefix(string(got), want) || len(got) != len(in) {
		t.Error("wrong result")
	}
}

// Long texts have an escape on every line, and must not cost the square of them.
func TestManyEscapes(t *testing.T) {
	in := `{"text":"` + strings.Repeat(`\n\"\\`, 1<<20) + `"}`
	began := time.Now()
	got, err := Transform([]byte(in))
	if err != nil {
		t.Fatal(err)
	}
	if d := time.Since(began); d > 3*time.Second {
		t.Errorf("took %v", d)
	}
	if string(got) != in {
		t.Error("wrong result")
	}
}

func TestStringEscapes(t *testing.T) {
	in := "a\"b\\c\b\f\n\r\t\x01\x1f é € 😀   � end"
	got := string(appendString(nil, []byte(in)))
	want := `"a\"b\\c\b\f\n\r\t\u0001\u001f é € 😀 ` + "  � end\""
	if got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
	if got := string(appendString(nil, []byte("x\xffy"))); got != "\"x�y\"" {
		t.Fatalf("invalid utf-8: %q", got)
	}
}

func TestLargeIntegersStayDistinct(t *testing.T) {
	a, _ := Transform([]byte(`{"id":9007199254740993}`))
	b, _ := Transform([]byte(`{"id":9007199254740992}`))
	if string(a) == string(b) {
		t.Fatalf("collision: %s", a)
	}
	for _, in := range []string{`12345678901234567890`, `1.2345678901234567890e19`, `12345678901234567890.0`} {
		got, err := Transform([]byte(in))
		if err != nil || string(got) != "12345678901234567890" {
			t.Fatalf("%s: %s %v", in, got, err)
		}
	}
	if got, _ := Transform([]byte(`9007199254740992`)); string(got) != "9007199254740992" {
		t.Fatalf("2^53: %s", got)
	}
}

func TestTrailingData(t *testing.T) {
	for _, in := range []string{`{"a":1} {}`, `{"a":1} x`, `{"a":1}]`} {
		if out, err := Transform([]byte(in)); err == nil {
			t.Errorf("Transform(%q) = %q, want an error", in, out)
		}
	}
	if _, err := Transform([]byte("{} \n")); err != nil {
		t.Error(err)
	}
}
