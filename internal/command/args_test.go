package command

import "testing"

// Same accept/reject rules as Redis' string2ll.
func TestParseInt(t *testing.T) {
	ok := map[string]int64{
		"0": 0, "1": 1, "-1": -1, "10": 10, "1234567890": 1234567890,
		"9223372036854775807":  9223372036854775807,
		"-9223372036854775808": -9223372036854775808,
	}
	for in, want := range ok {
		if got, valid := ParseInt([]byte(in)); !valid || got != want {
			t.Errorf("ParseInt(%q) = %d, %v; want %d", in, got, valid, want)
		}
	}
	bad := []string{"", "-", "+1", "01", "-0", "00", " 1", "1 ", "1a", "1.0", "0x10",
		"9223372036854775808", "-9223372036854775809", "123456789012345678901"}
	for _, in := range bad {
		if _, valid := ParseInt([]byte(in)); valid {
			t.Errorf("ParseInt(%q) accepted", in)
		}
	}
}
