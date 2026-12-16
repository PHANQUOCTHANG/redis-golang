package db

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// Digest returns a canonical text form of the whole dataset: every
// database, key, TTL and value, sorted. Two keyspaces with the same Digest
// hold the same data. Tests use it to check that a replayed AOF or a loaded
// snapshot rebuilt the dataset exactly, in the spirit of DEBUG DIGEST.
// Keys whose time has passed are left out. It is O(N log N): tests only.
func (ks *Keyspace) Digest(now int64) string {
	var b strings.Builder
	for _, d := range ks.dbs {
		var lines []string
		d.ForEach(now, func(k string, o *Object) bool {
			var l strings.Builder
			fmt.Fprintf(&l, "%q %s", k, o.Type)
			if when, ok := d.expires.Get([]byte(k)); ok {
				fmt.Fprintf(&l, " ttl=%d", when)
			}
			l.WriteString(" ")
			l.WriteString(digestValue(o))
			lines = append(lines, l.String())
			return true
		})
		if len(lines) == 0 {
			continue
		}
		slices.Sort(lines)
		fmt.Fprintf(&b, "db%d\n", d.ID)
		for _, l := range lines {
			b.WriteString(l)
			b.WriteByte('\n')
		}
	}
	return b.String()
}

func digestValue(o *Object) string {
	switch o.Type {
	case TypeString:
		return strconv.Quote(string(o.Bytes()))
	case TypeList:
		var parts []string
		it := o.List().Iter(0, false)
		for v, ok := it.Next(); ok; v, ok = it.Next() {
			parts = append(parts, strconv.Quote(string(v)))
		}
		return "[" + strings.Join(parts, " ") + "]"
	case TypeSet:
		m := slices.Clone(o.Set().Members())
		slices.Sort(m)
		for i := range m {
			m[i] = strconv.Quote(m[i])
		}
		return "{" + strings.Join(m, " ") + "}"
	case TypeHash:
		var parts []string
		o.Hash().ForEach(func(f string, v []byte) bool {
			parts = append(parts, strconv.Quote(f)+"="+strconv.Quote(string(v)))
			return true
		})
		slices.Sort(parts)
		return "{" + strings.Join(parts, " ") + "}"
	case TypeZSet:
		var parts []string
		for n := o.ZSet().List().First(); n != nil; n = n.Next() {
			parts = append(parts, strconv.Quote(n.Member)+"="+strconv.FormatFloat(n.Score, 'g', -1, 64))
		}
		return "[" + strings.Join(parts, " ") + "]"
	}
	return "?"
}
