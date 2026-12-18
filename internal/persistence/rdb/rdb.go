// Package rdb reads and writes snapshot files.
//
// The format is this project's own, built like Redis' RDB but simpler:
//
//	"RGODB" + 4-digit version
//	AUX    0xFA key value          metadata (server version, creation time)
//	SELECT 0xFE dbnum              the following keys belong to dbnum
//	EXPIRE 0xFC 8-byte unix ms     TTL of the next key
//	<type> key value               one key: type byte = db.Type
//	EOF    0xFF
//	8-byte CRC-64 (Jones, little endian) of everything before it
//
// Lengths are unsigned varints, strings are length-prefixed, scores are
// IEEE 754 doubles. The checksum detects a damaged or truncated file
// before any of it is trusted. Being a private format, a dump made by a
// real Redis cannot be loaded (see docs/PLAN.md §9).
package rdb

import (
	"hash/crc64"
)

const (
	magic   = "RGODB"
	version = 1

	opAux    = 0xFA
	opExpire = 0xFC
	opSelect = 0xFE
	opEOF    = 0xFF
)

// jonesTable is CRC-64/Jones, the variant Redis uses for RDB files (the
// polynomial is given in reversed form, as hash/crc64 expects).
var jonesTable = crc64.MakeTable(0x95AC9329AC4BC9B5)

// crcUpdate is Redis' crc64(): no initial or final inversion, which
// hash/crc64 applies, so they are undone around the call.
func crcUpdate(crc uint64, p []byte) uint64 {
	return ^crc64.Update(^crc, jonesTable, p)
}
