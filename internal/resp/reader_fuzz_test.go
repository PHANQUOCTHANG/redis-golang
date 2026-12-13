package resp

import (
	"bytes"
	"testing"
)

var fuzzSeeds = []string{
	"*1\r\n$4\r\nPING\r\n",
	"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n",
	"PING\r\n",
	"SET k \"a b\\x41\" 'c\\'d'\r\n",
	"*0\r\n*-1\r\n\r\n",
	"*2\r\n$4\r\nECHO\r\n$-1\r\n",
	"*1\r\n$99999999999\r\n",
	"+OK\r\n-ERR x\r\n:1\r\n$-1\r\n*2\r\n*1\r\n:2\r\n$1\r\na\r\n",
}

// FuzzReadCommand: arbitrary input must never panic, and every returned
// command must be non-empty.
func FuzzReadCommand(f *testing.F) {
	for _, s := range fuzzSeeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		r := NewReader(bytes.NewReader(data))
		for range 10_000 {
			args, err := r.ReadCommand()
			if err != nil {
				return
			}
			if len(args) == 0 {
				t.Fatal("ReadCommand returned an empty command")
			}
		}
	})
}

// FuzzReadValue: arbitrary input must never panic.
func FuzzReadValue(f *testing.F) {
	for _, s := range fuzzSeeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		r := NewReader(bytes.NewReader(data))
		for range 10_000 {
			if _, err := r.ReadValue(); err != nil {
				return
			}
		}
	})
}
