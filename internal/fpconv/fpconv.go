// Package fpconv formats a float64 the way Redis' deps/fpconv does
// (fpconv_dtoa, Grisu2 by Florian Loitsch, as adapted by night-shift).
//
// Why not strconv: both give digits that read back as the same float64,
// but Grisu2 does not always choose the closest of the shortest
// candidates, and sometimes uses one digit more. Redis prints sorted set
// scores with it, so a client comparing replies byte for byte would see
// 686425302438963.3 from Redis and 686425302438963.2 from strconv.
package fpconv

import (
	"math"
	"math/big"
)

// fp is a do-it-yourself floating point number: frac × 2^exp.
type fp struct {
	frac uint64
	exp  int
}

const (
	fracMask  = 0x000FFFFFFFFFFFFF
	expMask   = 0x7FF0000000000000
	hiddenBit = 0x0010000000000000
	expBias   = 1023 + 52

	npowers    = 87
	stepPowers = 8
	firstPower = -348 // 10^-348
	expMax     = -32
	expMin     = -60
)

// powersTen[i] is 10^(firstPower + i*stepPowers) as a normalized 64-bit
// significand (top bit set), rounded to nearest, and its binary exponent.
// It is the table hard-coded in fpconv's powers.h, computed here.
var powersTen = func() [npowers]fp {
	var t [npowers]fp
	ten := big.NewFloat(10).SetPrec(2048)
	for i := range t {
		e := firstPower + i*stepPowers
		v := new(big.Float).SetPrec(2048).SetInt64(1)
		p := new(big.Float).SetPrec(2048).SetInt64(1)
		for range abs(e) {
			p.Mul(p, ten)
		}
		if e < 0 {
			v.Quo(v, p)
		} else {
			v = p
		}
		// v = mant × 2^bexp with mant in [0.5, 1); scale it to 64 bits.
		mant := new(big.Float).SetPrec(2048)
		bexp := v.MantExp(mant)
		mant.SetMantExp(mant, 64)
		r := new(big.Float).SetPrec(64).SetMode(big.ToNearestEven).Set(mant)
		n, _ := r.Int(nil)
		if n.BitLen() > 64 { // rounding carried up to 2^64
			n.Rsh(n, 1)
			bexp++
		}
		t[i] = fp{frac: n.Uint64(), exp: bexp - 64}
	}
	return t
}()

var tens = [20]uint64{
	10000000000000000000, 1000000000000000000, 100000000000000000,
	10000000000000000, 1000000000000000, 100000000000000,
	10000000000000, 1000000000000, 100000000000,
	10000000000, 1000000000, 100000000,
	10000000, 1000000, 100000,
	10000, 1000, 100,
	10, 1,
}

func abs(x int) int {
	if x < 0 {
		return -x
	}
	return x
}

func findCachedPow10(exp int) (fp, int) {
	const oneLogTen = 0.30102999566398114
	approx := int(float64(-(exp + npowers)) * oneLogTen)
	idx := (approx - firstPower) / stepPowers
	for {
		current := exp + powersTen[idx].exp + 64
		if current < expMin {
			idx++
			continue
		}
		if current > expMax {
			idx--
			continue
		}
		return powersTen[idx], firstPower + idx*stepPowers
	}
}

func buildFp(bits uint64) fp {
	f := fp{frac: bits & fracMask, exp: int((bits & expMask) >> 52)}
	if f.exp != 0 {
		f.frac += hiddenBit
		f.exp -= expBias
	} else {
		f.exp = -expBias + 1
	}
	return f
}

func normalize(f *fp) {
	for f.frac&hiddenBit == 0 {
		f.frac <<= 1
		f.exp--
	}
	const shift = 64 - 52 - 1
	f.frac <<= shift
	f.exp -= shift
}

func normalizedBoundaries(f fp) (lower, upper fp) {
	upper.frac = (f.frac << 1) + 1
	upper.exp = f.exp - 1
	for upper.frac&(hiddenBit<<1) == 0 {
		upper.frac <<= 1
		upper.exp--
	}
	const uShift = 64 - 52 - 2
	upper.frac <<= uShift
	upper.exp -= uShift

	lShift := 1
	if f.frac == hiddenBit {
		lShift = 2
	}
	lower.frac = (f.frac << lShift) - 1
	lower.exp = f.exp - lShift
	lower.frac <<= lower.exp - upper.exp
	lower.exp = upper.exp
	return lower, upper
}

func multiply(a, b fp) fp {
	const lomask = 0x00000000FFFFFFFF
	ahBl := (a.frac >> 32) * (b.frac & lomask)
	alBh := (a.frac & lomask) * (b.frac >> 32)
	alBl := (a.frac & lomask) * (b.frac & lomask)
	ahBh := (a.frac >> 32) * (b.frac >> 32)
	tmp := (ahBl & lomask) + (alBh & lomask) + (alBl >> 32)
	tmp += 1 << 31 // round up
	return fp{frac: ahBh + (ahBl >> 32) + (alBh >> 32) + (tmp >> 32), exp: a.exp + b.exp + 64}
}

func roundDigit(digits []byte, delta, rem, kappa, frac uint64) {
	n := len(digits)
	for rem < frac && delta-rem >= kappa &&
		(rem+kappa < frac || frac-rem > rem+kappa-frac) {
		digits[n-1]--
		rem += kappa
	}
}

func generateDigits(w, upper, lower fp, digits []byte, k *int) []byte {
	wfrac := upper.frac - w.frac
	delta := upper.frac - lower.frac
	oneExp := uint(-upper.exp)
	oneFrac := uint64(1) << oneExp

	part1 := upper.frac >> oneExp
	part2 := upper.frac & (oneFrac - 1)

	kappa := 10
	for i := 10; kappa > 0; i++ { // tens[10] = 10^9
		div := tens[i]
		digit := part1 / div
		if digit != 0 || len(digits) > 0 {
			digits = append(digits, byte(digit)+'0')
		}
		part1 -= digit * div
		kappa--
		if tmp := (part1 << oneExp) + part2; tmp <= delta {
			*k += kappa
			roundDigit(digits, delta, tmp, div<<oneExp, wfrac)
			return digits
		}
	}

	unit := 18 // tens[18] = 10
	for {
		part2 *= 10
		delta *= 10
		kappa--
		digit := part2 >> oneExp
		if digit != 0 || len(digits) > 0 {
			digits = append(digits, byte(digit)+'0')
		}
		part2 &= oneFrac - 1
		if part2 < delta {
			*k += kappa
			roundDigit(digits, delta, part2, oneFrac, wfrac*tens[unit])
			return digits
		}
		unit--
	}
}

// grisu2 returns the digits of a finite, non-zero |d| and K such that
// |d| ≈ digits × 10^K.
func grisu2(bits uint64, digits []byte) ([]byte, int) {
	w := buildFp(bits)
	lower, upper := normalizedBoundaries(w)
	normalize(&w)
	cp, k := findCachedPow10(upper.exp)
	w = multiply(w, cp)
	upper = multiply(upper, cp)
	lower = multiply(lower, cp)
	lower.frac++
	upper.frac--
	K := -k
	digits = generateDigits(w, upper, lower, digits, &K)
	return digits, K
}

// AppendDtoa appends fpconv_dtoa(f): Grisu2 digits, written plain when
// the exponent is small (0.00001, 12345678.9, 9223372036854776000) and
// as d.ddde±X otherwise (1e-7, 1.5e+20).
func AppendDtoa(dst []byte, f float64) []byte {
	bits := math.Float64bits(f)
	neg := bits>>63 != 0
	if neg {
		dst = append(dst, '-')
	}
	switch {
	case math.IsNaN(f):
		return append(dst, "nan"...)
	case math.IsInf(f, 0):
		return append(dst, "inf"...)
	case f == 0:
		return append(dst, '0')
	}
	var buf [24]byte
	digits, K := grisu2(bits&^(1<<63), buf[:0])
	return emitDigits(dst, digits, K, neg)
}

func emitDigits(dst, digits []byte, K int, neg bool) []byte {
	nd := len(digits)
	exp := abs(K + nd - 1)

	// plain integer
	if K >= 0 && exp < nd+7 {
		dst = append(dst, digits...)
		for range K {
			dst = append(dst, '0')
		}
		return dst
	}
	// decimal without scientific notation
	if K < 0 && (K > -7 || exp < 4) {
		offset := nd - abs(K)
		if offset <= 0 { // < 1.0: leading zero
			dst = append(dst, "0."...)
			for range -offset {
				dst = append(dst, '0')
			}
			return append(dst, digits...)
		}
		dst = append(dst, digits[:offset]...)
		dst = append(dst, '.')
		return append(dst, digits[offset:]...)
	}
	// scientific notation
	limit := 18
	if neg {
		limit = 17
	}
	nd = min(nd, limit)
	dst = append(dst, digits[0])
	if nd > 1 {
		dst = append(dst, '.')
		dst = append(dst, digits[1:nd]...)
	}
	dst = append(dst, 'e')
	if K+nd-1 < 0 {
		dst = append(dst, '-')
	} else {
		dst = append(dst, '+')
	}
	// The exponent is written without padding: e+7, e+19, e+308.
	if exp >= 100 {
		dst = append(dst, byte(exp/100)+'0')
		exp %= 100
		dst = append(dst, byte(exp/10)+'0')
	} else if exp >= 10 {
		dst = append(dst, byte(exp/10)+'0')
	}
	return append(dst, byte(exp%10)+'0')
}
