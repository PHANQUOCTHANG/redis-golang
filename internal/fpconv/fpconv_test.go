package fpconv

import (
	"math"
	"math/rand/v2"
	"strconv"
	"testing"
)

// The generated table must equal the constants in fpconv's powers.h (and
// double-conversion's kCachedPowers).
func TestPowersTable(t *testing.T) {
	checks := []struct {
		i    int
		frac uint64
		exp  int
	}{
		{0, 0xfa8fd5a0081c0288, -1220}, // 10^-348
		{44, 0x9c40000000000000, -50},  // 10^4, exact
		{45, 0xe8d4a51000000000, -24},  // 10^12, exact
		{86, 0xaf87023b9bf0ee6b, 1066}, // 10^340
	}
	for _, c := range checks {
		if got := powersTen[c.i]; got.frac != c.frac || got.exp != c.exp {
			t.Errorf("powersTen[%d] = {%#x, %d}, want {%#x, %d}", c.i, got.frac, got.exp, c.frac, c.exp)
		}
	}
}

func TestAppendDtoa(t *testing.T) {
	// Expected strings come from Redis 7.4 (ZADD then ZSCORE), for values
	// that are not integers in [-2^62, 2^62]: those print as integers
	// before fpconv is reached.
	cases := []struct {
		f    float64
		want string
	}{
		{0.1, "0.1"},
		{0.00001, "0.00001"},
		{0.000001, "0.000001"},
		{1e-7, "1e-7"},
		{1.5e-6, "1.5e-6"},
		{123e-10, "1.23e-8"},
		{1.5e20, "1.5e+20"},
		{1e19, "1e+19"},
		{9223372036854775807, "9223372036854776000"},
		{1e21, "1e+21"},
		{123.456, "123.456"},
		{1.0 / 3, "0.3333333333333333"},
		{1e300, "1e+300"},
		{math.MaxFloat64, "1.7976931348623157e+308"},
		{5e-324, "5e-324"},
		{-12345678.9, "-12345678.9"},
		{-1.5e-7, "-1.5e-7"},
		{3.0000000000000004, "3.0000000000000004"},
		// Grisu2 picks other digits than the closest shortest ones here.
		{686425302438963.25, "686425302438963.3"},
		{-1242870493067794.75, "-1242870493067794.7"},
		{-1.7706706665906161e+210, "-1.7706706665906161e+210"},
		{math.Inf(1), "inf"},
		{math.Inf(-1), "-inf"},
		{0, "0"},
	}
	for _, c := range cases {
		if got := string(AppendDtoa(nil, c.f)); got != c.want {
			t.Errorf("AppendDtoa(%v) = %q, want %q", c.f, got, c.want)
		}
	}
}

// Whatever digits Grisu2 picks, they must read back as the same float64.
func TestRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	for range 200_000 {
		f := math.Float64frombits(rng.Uint64())
		if math.IsNaN(f) || math.IsInf(f, 0) {
			continue
		}
		s := string(AppendDtoa(nil, f))
		g, err := strconv.ParseFloat(s, 64)
		if err != nil || g != f {
			t.Fatalf("%v (%#x) printed as %q, reads back as %v (%v)", f, math.Float64bits(f), s, g, err)
		}
	}
}
