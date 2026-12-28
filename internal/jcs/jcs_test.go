package jcs

import (
	"bytes"
	"math"
	"testing"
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
		got, err := FormatNumber(c.in)
		if err != nil {
			t.Fatalf("%v: %v", c.in, err)
		}
		if got != c.want {
			t.Errorf("FormatNumber(%v) = %q, want %q", c.in, got, c.want)
		}
	}
	if _, err := FormatNumber(math.NaN()); err == nil {
		t.Error("NaN: want error")
	}
	if _, err := FormatNumber(math.Inf(1)); err == nil {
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

func TestMarshalStableAcrossMapOrder(t *testing.T) {
	a, _ := Marshal(map[string]any{"x": 1, "y": []int{1, 2}, "a": "s"})
	b, _ := Marshal(map[string]any{"a": "s", "y": []int{1, 2}, "x": 1.0})
	if string(a) != string(b) {
		t.Fatalf("%s != %s", a, b)
	}
}

func FuzzTransformIdempotent(f *testing.F) {
	for _, s := range []string{`{"a":1}`, `[1.5e300,"x",null]`, `{"b":{"c":[true]}}`, `0.1`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		once, err := Transform(data)
		if err != nil {
			return
		}
		twice, err := Transform(once)
		if err != nil {
			t.Fatalf("canonical output %s does not parse: %v", once, err)
		}
		if string(once) != string(twice) {
			t.Fatalf("not idempotent: %s -> %s", once, twice)
		}
	})
}

func TestStringEscapes(t *testing.T) {
	in := "a\"b\\c\b\f\n\r\t\x01\x1f é € 😀   � end"
	var buf bytes.Buffer
	writeString(&buf, in)
	want := `"a\"b\\c\b\f\n\r\t\u0001\u001f é € 😀 ` + "  � end\""
	if buf.String() != want {
		t.Fatalf("got  %s\nwant %s", buf.String(), want)
	}
	buf.Reset()
	writeString(&buf, "x\xffy")
	if buf.String() != "\"x�y\"" {
		t.Fatalf("invalid utf-8: %q", buf.String())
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
