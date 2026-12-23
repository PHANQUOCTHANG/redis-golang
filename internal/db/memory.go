package db

import (
	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/quicklist"
	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/skiplist"
)

// Memory estimation.
//
// Redis asks its allocator how many bytes each allocation really took
// (zmalloc_size), so used_memory is exact. Go has a garbage collector: the
// heap holds garbage until the next cycle, and runtime.ReadMemStats stops
// the world, which is too slow to call on every write. So the keyspace
// keeps an estimate instead, updated on every change:
//
//   - every Object remembers the size it was counted with (Object.mem);
//   - every change to a key (SetKey, Delete, expiration, Touch after an
//     in-place change) recomputes that object's size and adds the
//     difference to its database's total.
//
// The size of a value is built from the layout of the Go structures that
// hold it (64-bit), each allocation rounded up to Go's size classes.
// Containers with more than memSamples elements are not walked: the size
// of memSamples elements is extrapolated, as Redis' MEMORY USAGE does, so
// a write to a million-element hash stays O(1). The estimate decides
// eviction (maxmemory); INFO memory shows it next to the runtime's own
// figures, which include garbage and everything that is not the dataset.

// memSamples elements of a container are measured to estimate its size.
const memSamples = 16

// Sizes of the Go structures behind the keyspace (64-bit), before rounding.
const (
	objectStruct   = 32 // Object: Value (16) + mem (8) + LRU (4) + Type (1)
	sliceBox       = 24 // a []byte stored in an interface: its header is boxed
	stringHeader   = 16
	sliceHeader    = 24
	pointerSize    = 8
	keyEntryStruct = 40 // dict entry: key (16) + *Object (8) + hash (8) + next (8)
	ttlEntryStruct = 40 // dict entry: key (16) + int64 (8) + hash (8) + next (8)

	dictStruct     = 80 // dict.Dict: two bucket slices, two counters, two ints
	hashEntry      = 56 // entry[[]byte]: key (16) + value header (24) + hash + next
	setStruct      = 32 // set.Set: *dict + members slice
	setEntry       = 40 // entry[int]
	zsetStruct     = 16 // zset.ZSet: *dict + *skiplist
	zsetEntry      = 40 // entry[float64]
	skiplistStruct = 48
	skipNodeStruct = 56 // Member (16) + Score (8) + backward (8) + levels (24)
	skipLink       = 16 // one level: forward (8) + span (8)
	listStruct     = 32
	listNodeStruct = 56 // prev, next, buf header, lo, hi
)

// sizeClasses are the Go allocator's size classes up to 32 KiB
// (runtime/sizeclasses.go). An allocation takes the smallest class that
// fits; larger ones take whole 8 KiB pages.
var sizeClasses = [...]int64{
	8, 16, 24, 32, 48, 64, 80, 96, 112, 128, 144, 160, 176, 192, 208, 224,
	240, 256, 288, 320, 352, 384, 416, 448, 480, 512, 576, 640, 704, 768,
	896, 1024, 1152, 1280, 1408, 1536, 1792, 2048, 2304, 2688, 3072, 3200,
	3456, 4096, 4864, 5376, 6144, 6528, 6784, 6912, 8192, 9472, 9728, 10240,
	10880, 12288, 13568, 14336, 16384, 18432, 19072, 20480, 21760, 24576,
	27264, 28672, 32768,
}

// Lookup tables from a size to its class, as the runtime builds them:
// by 8-byte steps up to 1024 bytes, by 128-byte steps above.
var (
	classBy8   [1024/8 + 1]int64
	classBy128 [(32768-1024)/128 + 1]int64
)

func init() {
	c := 0
	for i := range classBy8 {
		for sizeClasses[c] < int64(i*8) {
			c++
		}
		classBy8[i] = sizeClasses[c]
	}
	for i := range classBy128 {
		for sizeClasses[c] < int64(1024+i*128) {
			c++
		}
		classBy128[i] = sizeClasses[c]
	}
}

// allocSize is what an allocation of n bytes really takes on the heap.
func allocSize(n int) int64 {
	switch {
	case n <= 0:
		return 0
	case n <= 1024:
		return classBy8[(n+7)>>3]
	case n <= 32768:
		return classBy128[(n-1024+127)>>7]
	}
	const page = 8192
	return int64((n + page - 1) / page * page)
}

// keyOverhead is what a key costs besides its value: its entry in the
// database's table and the key string.
func keyOverhead(key string) int64 {
	return allocSize(keyEntryStruct) + allocSize(len(key))
}

// ttlOverhead is what an expire time costs: an entry in the expires table,
// with its own copy of the key.
func ttlOverhead(key string) int64 {
	return allocSize(ttlEntryStruct) + allocSize(len(key))
}

// MemoryUsage estimates the bytes held by the value. Containers with more
// than samples elements are estimated from samples of them; samples <= 0
// measures every element.
func (o *Object) MemoryUsage(samples int) int64 {
	size := allocSize(objectStruct)
	switch o.Type {
	case TypeString:
		size += allocSize(sliceBox) + allocSize(cap(o.Bytes()))
	case TypeList:
		size += listMemory(o.List(), samples)
	case TypeHash:
		h := o.Hash()
		size += allocSize(dictStruct) + int64(h.Buckets())*pointerSize
		var sum int64
		n := 0
		h.ForEach(func(f string, v []byte) bool {
			sum += allocSize(hashEntry) + allocSize(len(f)) + allocSize(cap(v))
			n++
			return samples <= 0 || n < samples
		})
		size += extrapolate(sum, n, h.Len())
	case TypeSet:
		s := o.Set()
		members := s.Members()
		size += allocSize(setStruct) + allocSize(dictStruct) + int64(s.Buckets())*pointerSize +
			allocSize(cap(members)*stringHeader)
		var sum int64
		n := sampleCount(len(members), samples)
		for i := range n {
			// Evenly spread over the members, not only the oldest ones.
			m := members[i*len(members)/n]
			sum += allocSize(setEntry) + allocSize(len(m))
		}
		size += extrapolate(sum, n, len(members))
	case TypeZSet:
		z := o.ZSet()
		// The skiplist's header node has every level.
		size += allocSize(zsetStruct) + allocSize(dictStruct) + int64(z.Buckets())*pointerSize +
			allocSize(skiplistStruct) + allocSize(skipNodeStruct) + allocSize(32*skipLink)
		var sum int64
		n := 0
		for node := z.List().First(); node != nil && (samples <= 0 || n < samples); node = node.Next() {
			// The dict and the skiplist share the member string.
			sum += allocSize(zsetEntry) + skipNodeMemory(node.Levels()) + allocSize(len(node.Member))
			n++
		}
		size += extrapolate(sum, n, z.Len())
	}
	return size
}

// skipNodeMemory is the size of a skiplist node: one object up to
// skiplist.InlineLevels levels, two above.
func skipNodeMemory(levels int) int64 {
	if levels <= skiplist.InlineLevels {
		return allocSize(skipNodeStruct + levels*skipLink)
	}
	return allocSize(skipNodeStruct) + allocSize(levels*skipLink)
}

func listMemory(l *quicklist.List, samples int) int64 {
	size := allocSize(listStruct) +
		int64(l.Nodes())*(allocSize(listNodeStruct)+allocSize(quicklist.NodeSize*sliceHeader))
	var sum int64
	n := 0
	it := l.Iter(0, false)
	for v, ok := it.Next(); ok && (samples <= 0 || n < samples); v, ok = it.Next() {
		sum += allocSize(cap(v))
		n++
	}
	return size + extrapolate(sum, n, l.Len())
}

// sampleCount is how many of n elements to measure.
func sampleCount(n, samples int) int {
	if samples <= 0 || n < samples {
		return n
	}
	return samples
}

// extrapolate scales the size of n measured elements to total elements.
func extrapolate(sum int64, n, total int) int64 {
	if n == 0 || n == total {
		return sum
	}
	return sum * int64(total) / int64(n)
}

// account recomputes the size of the object at key and adds the change to
// the database's total.
func (d *DB) account(o *Object) {
	size := o.MemoryUsage(memSamples)
	d.used += size - o.mem
	o.mem = size
}

// MemoryUsage estimates the bytes held by key: its value, its entry in the
// table and its expire time. ok is false if the key does not exist.
func (d *DB) MemoryUsage(key []byte, samples int, now int64) (size int64, ok bool) {
	o := d.Peek(key, now)
	if o == nil {
		return 0, false
	}
	size = o.MemoryUsage(samples) + keyOverhead(string(key))
	if _, ttl := d.expires.Get(key); ttl {
		size += ttlOverhead(string(key))
	}
	return size, true
}

// RecountMemory recomputes UsedMemory from scratch, measuring every
// value again. Tests compare it with the running total.
func (ks *Keyspace) RecountMemory() int64 {
	var total int64
	for _, d := range ks.dbs {
		d.dict.ForEach(func(k string, o *Object) bool {
			total += o.MemoryUsage(memSamples) + keyOverhead(k)
			return true
		})
		d.expires.ForEach(func(k string, _ int64) bool {
			total += ttlOverhead(k)
			return true
		})
		total += int64(d.dict.Buckets()+d.expires.Buckets()) * pointerSize
	}
	return total
}

// UsedMemory is the estimated size of the dataset in bytes: keys, values,
// expire times and the tables' bucket arrays.
func (ks *Keyspace) UsedMemory() int64 {
	var total int64
	for _, d := range ks.dbs {
		total += d.used + int64(d.dict.Buckets()+d.expires.Buckets())*pointerSize
	}
	return total
}
