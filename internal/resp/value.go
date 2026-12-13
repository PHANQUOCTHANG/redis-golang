// Package resp implements the Redis serialization protocol (RESP2).
//
// The reader is built for a server: it parses commands sent by clients
// (multibulk arrays and inline commands) and never trusts lengths announced
// by the peer when allocating memory.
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
)

// Value is a decoded RESP2 value.
//
// Str holds the payload of simple strings, errors and bulk strings.
// Null is set for the null bulk string ($-1) and the null array (*-1).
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
	}
	return fmt.Sprintf("<invalid type %q>", byte(v.Type))
}
