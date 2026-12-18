package command

import (
	"testing"

	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/quicklist"
	"github.com/PHANQUOCTHANG/redis-golang/internal/db"
)

// List commands arrive in phase 2; plant a list object directly to check
// that every string command refuses it.
func TestStringCommandsRejectOtherTypes(t *testing.T) {
	r := Builtin()
	c := newTestCtx(1)
	c.DB.SetKey([]byte("lst"), db.NewList(quicklist.New()), false, testNow)

	for _, args := range [][]string{
		{"GET", "lst"}, {"STRLEN", "lst"}, {"APPEND", "lst", "x"}, {"INCR", "lst"}, {"DECRBY", "lst", "1"},
		{"INCRBYFLOAT", "lst", "1"}, {"GETRANGE", "lst", "0", "1"}, {"SETRANGE", "lst", "0", "x"},
		{"GETDEL", "lst"}, {"GETEX", "lst"}, {"SET", "lst", "v", "GET"},
	} {
		if got := run(t, r, c, args...); got != "-"+ErrWrongType {
			t.Errorf("%q = %s", args, got)
		}
	}
	// Commands that do not care about the old type.
	if got := run(t, r, c, "MGET", "lst"); got != "[$nil]" {
		t.Errorf("MGET = %s", got)
	}
	if got := run(t, r, c, "SETNX", "lst", "v"); got != ":0" {
		t.Errorf("SETNX = %s", got)
	}
	if o := c.DB.LookupRead([]byte("lst"), testNow); o.Type != db.TypeList {
		t.Fatal("a refused command modified the key")
	}
	if got := run(t, r, c, "SET", "lst", "v"); got != "+OK" {
		t.Errorf("SET = %s", got)
	}
	if got := run(t, r, c, "GET", "lst"); got != `"v"` {
		t.Errorf("GET after SET = %s", got)
	}
}

// Values checked against Redis 7.4, which computes in x87 long double.
func TestLongDouble(t *testing.T) {
	add := func(a, b string) string {
		x, ok1 := parseLongDouble([]byte(a))
		y, ok2 := parseLongDouble([]byte(b))
		if !ok1 || !ok2 {
			return "parse error"
		}
		s, ok := addLongDouble(x, y)
		if !ok {
			return "nan or inf"
		}
		return string(formatLongDouble(s))
	}
	tests := []struct{ a, b, want string }{
		{"0.1", "0.2", "0.3"},
		{"10.5", "0.1", "10.6"},
		{"5000", "1e-20", "5000"},
		{"1", "-2.5", "-1.5"},
		{"0", "-0.0", "0"},
		{"0", "-1e-20", "0"},
		{"0", "1.23456789012345678901234", "1.23456789012345679"},
		{"123456789012345678", "1", "123456789012345679"},
		{"0", "0x10", "16"},
		{"0", "3.0000000000000000001", "3"},
		{"1e308", "1e308", "199999999999999999993371759311691291321120199694831134415594095989843469737676123744200253843777078640893494450108026446304269499187921167194841628860392837535918200039206381557326219209014213335878306791577877829121087126122536729803237260434173178506889763247582601711514636284849020905456510092687857156096"},
		{"1", "inf", "nan or inf"},
		{"1", "-infinity", "nan or inf"},
	}
	for _, tt := range tests {
		if got := add(tt.a, tt.b); got != tt.want {
			t.Errorf("%s + %s = %s, want %s", tt.a, tt.b, got, tt.want)
		}
	}
	for _, bad := range []string{"", " 1", "1 ", "nan", "NaN", "1_0", "0b1", "0o7", "1e", "abc", "1e5000", "1e-5000", "--1", "+-1"} {
		if _, ok := parseLongDouble([]byte(bad)); ok {
			t.Errorf("parseLongDouble(%q) accepted", bad)
		}
	}
}
