// Package quicklist is the list behind Redis' List type: a doubly linked
// list of fixed-size chunks ("nodes"), each holding up to NodeSize elements
// in an array.
//
// Why chunks: a plain linked list costs one allocation and two pointers per
// element and is slow to walk; a single slice makes LPUSH O(N). Chunks give
// O(1) push and pop at both ends, a cheap walk (one pointer hop per
// NodeSize elements) and little overhead per element.
//
// Each node keeps its elements in buf[lo:hi]. A node created by a push at
// the head is filled from its end (lo moves down), one created at the tail
// from its start (hi moves up), so repeated pushes on one side never shift
// elements.
//
// Elements are []byte owned by the list: callers must not modify a slice
// after pushing it, nor one returned by the list.
package quicklist

// NodeSize is the capacity of one node.
const NodeSize = 128

type node struct {
	prev, next *node
	buf        [][]byte // len(buf) == NodeSize
	lo, hi     int      // elements are buf[lo:hi]
}

func newNode(atEnd bool) *node {
	n := &node{buf: make([][]byte, NodeSize)}
	if atEnd {
		n.lo, n.hi = NodeSize, NodeSize
	}
	return n
}

func (n *node) len() int        { return n.hi - n.lo }
func (n *node) full() bool      { return n.len() == NodeSize }
func (n *node) at(i int) []byte { return n.buf[n.lo+i] }

// insert puts v at position i (0 ≤ i ≤ len) of a node that is not full,
// shifting whichever side has room.
func (n *node) insert(i int, v []byte) {
	p := n.lo + i
	if n.hi < NodeSize && (n.lo == 0 || i >= n.len()/2) {
		copy(n.buf[p+1:n.hi+1], n.buf[p:n.hi])
		n.buf[p] = v
		n.hi++
		return
	}
	copy(n.buf[n.lo-1:p-1], n.buf[n.lo:p])
	n.lo--
	n.buf[p-1] = v
}

// remove deletes the element at position i, shifting the shorter side.
func (n *node) remove(i int) {
	p := n.lo + i
	if i < n.len()/2 {
		copy(n.buf[n.lo+1:p+1], n.buf[n.lo:p])
		n.buf[n.lo] = nil
		n.lo++
		return
	}
	copy(n.buf[p:n.hi-1], n.buf[p+1:n.hi])
	n.hi--
	n.buf[n.hi] = nil
}

// List is a quicklist. The zero value is an empty list.
type List struct {
	head, tail *node
	length     int
	nodes      int
}

// New returns an empty list.
func New() *List { return &List{} }

// Len returns the number of elements.
func (l *List) Len() int { return l.length }

// Nodes returns the number of chunks, for memory estimates.
func (l *List) Nodes() int { return l.nodes }

// PushFront adds v at the head.
func (l *List) PushFront(v []byte) {
	h := l.head
	if h == nil || h.full() {
		h = newNode(true)
		l.linkBefore(h, l.head)
	} else if h.lo == 0 {
		// Room only at the end: move the elements there once, then the
		// next pushes at the head are O(1) again.
		k := h.len()
		copy(h.buf[NodeSize-k:], h.buf[:k])
		clear(h.buf[:NodeSize-k])
		h.lo, h.hi = NodeSize-k, NodeSize
	}
	h.lo--
	h.buf[h.lo] = v
	l.length++
}

// PushBack adds v at the tail.
func (l *List) PushBack(v []byte) {
	t := l.tail
	if t == nil || t.full() {
		t = newNode(false)
		l.linkAfter(t, l.tail)
	} else if t.hi == NodeSize {
		k := t.len()
		copy(t.buf[:k], t.buf[t.lo:])
		clear(t.buf[k:])
		t.lo, t.hi = 0, k
	}
	t.buf[t.hi] = v
	t.hi++
	l.length++
}

// PopFront removes and returns the head, ok=false if the list is empty.
func (l *List) PopFront() (v []byte, ok bool) {
	h := l.head
	if h == nil {
		return nil, false
	}
	v = h.buf[h.lo]
	h.buf[h.lo] = nil
	h.lo++
	l.length--
	if h.len() == 0 {
		l.unlink(h)
	}
	return v, true
}

// PopBack removes and returns the tail, ok=false if the list is empty.
func (l *List) PopBack() (v []byte, ok bool) {
	t := l.tail
	if t == nil {
		return nil, false
	}
	t.hi--
	v = t.buf[t.hi]
	t.buf[t.hi] = nil
	l.length--
	if t.len() == 0 {
		l.unlink(t)
	}
	return v, true
}

// locate returns the node holding element i (0 ≤ i < Len) and the
// position of the element in it, walking from the nearer end.
func (l *List) locate(i int) (*node, int) {
	if i < l.length/2 {
		n := l.head
		for i >= n.len() {
			i -= n.len()
			n = n.next
		}
		return n, i
	}
	n, j := l.tail, l.length-1-i // j counts from the tail
	for j >= n.len() {
		j -= n.len()
		n = n.prev
	}
	return n, n.len() - 1 - j
}

// Index returns element i, 0 ≤ i < Len.
func (l *List) Index(i int) []byte {
	n, p := l.locate(i)
	return n.at(p)
}

// Set replaces element i, 0 ≤ i < Len.
func (l *List) Set(i int, v []byte) {
	n, p := l.locate(i)
	n.buf[n.lo+p] = v
}

// Insert puts v at position i, 0 ≤ i ≤ Len: the element now at i and the
// following ones move one place towards the tail.
func (l *List) Insert(i int, v []byte) {
	switch i {
	case 0:
		l.PushFront(v)
		return
	case l.length:
		l.PushBack(v)
		return
	}
	n, p := l.locate(i)
	if n.full() {
		// Split: the second half moves to a new node after n.
		m := newNode(false)
		half := NodeSize / 2
		copy(m.buf, n.buf[n.lo+half:n.hi])
		clear(n.buf[n.lo+half : n.hi])
		m.hi = NodeSize - half
		n.hi = n.lo + half
		l.linkAfter(m, n)
		if p > half {
			n, p = m, p-half
		}
	}
	n.insert(p, v)
	l.length++
}

// Remove deletes element i, 0 ≤ i < Len.
func (l *List) Remove(i int) {
	n, p := l.locate(i)
	n.remove(p)
	l.length--
	l.shrunk(n, true, true)
}

// Iterator walks the list from a position towards the tail or the head.
type Iterator struct {
	n       *node
	p       int // position in n of the next element
	reverse bool
}

// Iter returns an iterator whose first element is element i (0 ≤ i < Len),
// moving towards the tail, or towards the head if reverse is set. For an
// empty list or i out of range the iterator yields nothing.
func (l *List) Iter(i int, reverse bool) Iterator {
	if i < 0 || i >= l.length {
		return Iterator{}
	}
	n, p := l.locate(i)
	return Iterator{n: n, p: p, reverse: reverse}
}

// Next returns the next element, ok=false at the end.
func (it *Iterator) Next() (v []byte, ok bool) {
	if it.n == nil {
		return nil, false
	}
	v = it.n.at(it.p)
	if it.reverse {
		it.p--
		if it.p < 0 {
			it.n = it.n.prev
			if it.n != nil {
				it.p = it.n.len() - 1
			}
		}
	} else {
		it.p++
		if it.p >= it.n.len() {
			it.n, it.p = it.n.next, 0
		}
	}
	return v, true
}

// RemoveFunc deletes up to limit elements for which match is true (all of
// them if limit ≤ 0), scanning from the head, or from the tail if reverse
// is set. It returns how many it deleted.
func (l *List) RemoveFunc(match func([]byte) bool, limit int, reverse bool) int {
	removed := 0
	n := l.head
	if reverse {
		n = l.tail
	}
	for n != nil && (limit <= 0 || removed < limit) {
		next := n.next
		if reverse {
			next = n.prev
		}
		removed += n.filter(match, limit-removed, limit > 0, reverse)
		// Merge only with the neighbour already scanned: the other one is
		// visited next and must stay linked.
		if reverse {
			l.shrunk(n, false, true)
		} else {
			l.shrunk(n, true, false)
		}
		n = next
	}
	l.length -= removed
	return removed
}

// filter deletes up to max matching elements of n (no limit unless
// limited), keeping order, and returns how many it deleted.
func (n *node) filter(match func([]byte) bool, max int, limited, reverse bool) int {
	removed := 0
	if !reverse {
		w := n.lo
		for r := n.lo; r < n.hi; r++ {
			v := n.buf[r]
			if (!limited || removed < max) && match(v) {
				removed++
				continue
			}
			n.buf[w] = v
			w++
		}
		clear(n.buf[w:n.hi])
		n.hi = w
		return removed
	}
	w := n.hi - 1
	for r := n.hi - 1; r >= n.lo; r-- {
		v := n.buf[r]
		if (!limited || removed < max) && match(v) {
			removed++
			continue
		}
		n.buf[w] = v
		w--
	}
	clear(n.buf[n.lo : w+1])
	n.lo = w + 1
	return removed
}

// Trim keeps elements start..stop (inclusive, 0 ≤ start ≤ stop < Len) and
// deletes the others. Use Clear to delete everything.
func (l *List) Trim(start, stop int) {
	l.deleteFront(start)
	l.deleteBack(l.length - (stop - start + 1))
}

// deleteFront deletes the first k elements, whole nodes at a time.
func (l *List) deleteFront(k int) {
	for k > 0 {
		h := l.head
		if h.len() <= k {
			k -= h.len()
			l.length -= h.len()
			l.unlink(h)
			continue
		}
		clear(h.buf[h.lo : h.lo+k])
		h.lo += k
		l.length -= k
		return
	}
}

// deleteBack deletes the last k elements, whole nodes at a time.
func (l *List) deleteBack(k int) {
	for k > 0 {
		t := l.tail
		if t.len() <= k {
			k -= t.len()
			l.length -= t.len()
			l.unlink(t)
			continue
		}
		clear(t.buf[t.hi-k : t.hi])
		t.hi -= k
		l.length -= k
		return
	}
}

// Clear deletes every element.
func (l *List) Clear() { *l = List{} }

// shrunk drops n if it is empty, or merges it with its previous (withPrev)
// or next (withNext) node when both fit in half a node, so that deletions
// do not leave the list as many nearly empty nodes (slow to walk, wasteful
// in memory).
func (l *List) shrunk(n *node, withPrev, withNext bool) {
	if n.len() == 0 {
		l.unlink(n)
		return
	}
	if n.len() > NodeSize/4 {
		return
	}
	if p := n.prev; withPrev && p != nil && p.len()+n.len() <= NodeSize/2 {
		l.mergeInto(p, n)
	} else if x := n.next; withNext && x != nil && x.len()+n.len() <= NodeSize/2 {
		l.mergeInto(n, x)
	}
}

// mergeInto appends the elements of b (a's next node) to a and drops b.
func (l *List) mergeInto(a, b *node) {
	if a.hi+b.len() > NodeSize {
		k := a.len()
		copy(a.buf[:k], a.buf[a.lo:a.hi])
		clear(a.buf[k:a.hi])
		a.lo, a.hi = 0, k
	}
	copy(a.buf[a.hi:], b.buf[b.lo:b.hi])
	a.hi += b.len()
	l.unlink(b)
}

func (l *List) linkBefore(n, at *node) {
	n.next = at
	if at == nil { // empty list
		l.head, l.tail = n, n
	} else {
		n.prev = at.prev
		if at.prev == nil {
			l.head = n
		} else {
			at.prev.next = n
		}
		at.prev = n
	}
	l.nodes++
}

func (l *List) linkAfter(n, at *node) {
	n.prev = at
	if at == nil {
		l.head, l.tail = n, n
	} else {
		n.next = at.next
		if at.next == nil {
			l.tail = n
		} else {
			at.next.prev = n
		}
		at.next = n
	}
	l.nodes++
}

func (l *List) unlink(n *node) {
	if n.prev == nil {
		l.head = n.next
	} else {
		n.prev.next = n.next
	}
	if n.next == nil {
		l.tail = n.prev
	} else {
		n.next.prev = n.prev
	}
	n.prev, n.next = nil, nil
	l.nodes--
}
