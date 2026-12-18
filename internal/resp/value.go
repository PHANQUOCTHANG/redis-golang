// Package resp implements the Redis serialization protocol: RESP2, and the
// RESP3 types a client may choose with HELLO 3.
//
// The reader is built for a server: it parses commands sent by clients
// (multibulk arrays and inline commands) and never trusts lengths announced
// by the peer when allocating memory. It can also read replies (ReadValue),
// which tests use.
package resp

import "fmt"

// Type is the first byte of a RESP value.
type Type byte

const (
	SimpleString Type = '+'
	Error        Type = '-'
	Integer      Type = ':'
	BulkString   Type = '$'
	Array        Type = '*'

	// RESP3 types.
	Null      Type = '_'
	Double    Type = ','
	Boolean   Type = '#'
	BigNumber Type = '('
	Verbatim  Type = '='
	Map       Type = '%' // Array holds the keys and values, alternating
	Set       Type = '~'
	Push      Type = '>'
)

// Value is a decoded RESP value.
//
// Str holds the payload of simple strings, errors, bulk strings and of the
// RESP3 scalars (double, boolean, big number, verbatim string). Array holds
// the elements of arrays, sets and pushes, and of maps (keys and values
// alternating). Null is set for the null bulk string ($-1) and the null
// array (*-1); the RESP3 null has its own type.
type Value struct {
	Type  Type
	Str   []byte
	Int   int64
	Array []Value
	Null  bool
}

func (v Value) String() string {
	switch v.Type {
	case SimpleString, Error:
		return fmt.Sprintf("%c%s", v.Type, v.Str)
	case Integer:
		return fmt.Sprintf(":%d", v.Int)
	case BulkString:
		if v.Null {
			return "$nil"
		}
		return fmt.Sprintf("%q", v.Str)
	case Array:
		if v.Null {
			return "*nil"
		}
		return fmt.Sprintf("%v", v.Array)
	case Null:
		return "_"
	case Double, Boolean, BigNumber:
		return fmt.Sprintf("%c%s", v.Type, v.Str)
	case Verbatim:
		return fmt.Sprintf("=%q", v.Str)
	case Map, Set, Push:
		return fmt.Sprintf("%c%v", v.Type, v.Array)
	}
	return fmt.Sprintf("<invalid type %q>", byte(v.Type))
}
