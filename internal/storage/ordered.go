package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/CefasDb/cefasdb/pkg/types"
)

// Ordered bytes sort like the values that they encode: numbers by value, strings and
// binary values byte by byte, and all values of a type together. Equal numbers have the
// same bytes, however they are written. No value's bytes are the start of another's, so
// those of several values one after the other sort by the first value, then by the next.

// The first byte of a value.
const (
	orderedNegative = 0x10 + iota
	orderedZero
	orderedPositive
	orderedString
	orderedBinary
)

// AppendOrdered appends the ordered bytes of a key attribute.
func AppendOrdered(dst []byte, v types.AttributeValue) ([]byte, error) {
	switch v.T {
	case types.AttrS:
		return AppendEscaped(append(dst, orderedString), []byte(v.S)), nil
	case types.AttrB:
		return AppendEscaped(append(dst, orderedBinary), v.B), nil
	case types.AttrN:
		return appendOrderedNumber(dst, v.N)
	}
	return nil, types.ErrInvalidKeyType
}

// AppendEscaped appends bytes with an end that sorts before all that can come instead.
func AppendEscaped(dst, raw []byte) []byte {
	for {
		i := bytes.IndexByte(raw, 0)
		if i < 0 {
			return append(append(dst, raw...), 0, 1)
		}
		dst = append(append(dst, raw[:i]...), 0, 0xff)
		raw = raw[i+1:]
	}
}

// appendOrderedNumber writes a number as 0.d1d2d3… × 10^e: its sign, e, and two digits
// per byte. All bytes of a negative number are inverted, so that the larger ones come
// first.
func appendOrderedNumber(dst []byte, s string) ([]byte, error) {
	negative, digits, e, err := decimal(s)
	if err != nil {
		return nil, err
	}
	if digits == "" {
		return append(dst, orderedZero), nil
	}
	sign := byte(orderedPositive)
	if negative {
		sign = orderedNegative
	}
	dst = append(dst, sign)
	from := len(dst)
	dst = binary.BigEndian.AppendUint16(dst, uint16(e+1<<15))
	for i := 0; i < len(digits); i += 2 {
		pair := 10 * (digits[i] - '0')
		if i+1 < len(digits) {
			pair += digits[i+1] - '0'
		}
		dst = append(dst, pair+1)
	}
	dst = append(dst, 0)
	if negative {
		for i := from; i < len(dst); i++ {
			dst[i] = ^dst[i]
		}
	}
	return dst, nil
}

const (
	maxNumberLen      = 1024
	maxNumberExponent = 1024
)

// ErrNotNumber means that a value of type N, or one in place of it, is no number.
var ErrNotNumber = errors.New("cefas: not a number")

// decimal takes a number apart: it is 0.digits × 10^e, with neither a first nor a last
// digit 0. Zero has no digits. A short text such as 1e999999999 can stand for a number of
// any size, so there are bounds.
func decimal(s string) (negative bool, digits string, e int, err error) {
	bad := func() (bool, string, int, error) { return false, "", 0, fmt.Errorf("%w: %.40q", ErrNotNumber, s) }
	if len(s) > maxNumberLen {
		return bad()
	}
	rest := s
	if rest != "" && (rest[0] == '-' || rest[0] == '+') {
		negative, rest = rest[0] == '-', rest[1:]
	}
	if i := strings.IndexAny(rest, "eE"); i >= 0 {
		if e, err = strconv.Atoi(rest[i+1:]); err != nil || e > maxNumberExponent || e < -maxNumberExponent {
			return bad()
		}
		rest = rest[:i]
	}
	whole, fraction, _ := strings.Cut(rest, ".")
	digits = whole + fraction
	if digits == "" || strings.Trim(digits, "0123456789") != "" {
		return bad()
	}
	e += len(whole)
	digits = strings.TrimRight(digits, "0")
	trimmed := strings.TrimLeft(digits, "0")
	e -= len(digits) - len(trimmed)
	return negative && trimmed != "", trimmed, e, nil
}

// CompareOrdered compares two key attributes like their ordered bytes.
func CompareOrdered(a, b types.AttributeValue) (int, error) {
	if a.T == b.T {
		switch a.T {
		case types.AttrS:
			return strings.Compare(a.S, b.S), nil
		case types.AttrB:
			return bytes.Compare(a.B, b.B), nil
		}
	}
	x, err := AppendOrdered(nil, a)
	if err != nil {
		return 0, err
	}
	y, err := AppendOrdered(nil, b)
	return bytes.Compare(x, y), err
}
