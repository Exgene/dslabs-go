package deep

import (
	"bytes"
	"encoding/binary"
	"hash/maphash"
	"math"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"
	"unsafe"
)

// Hash is a 128-bit structural fingerprint of a value. Two values with equal
// fingerprints are considered equal by the framework. Fingerprints are only
// meaningful within a single process.
type Hash [2]uint64

// IsZero reports whether h is the zero Hash.
func (h Hash) IsZero() bool { return h[0] == 0 && h[1] == 0 }

// Add combines two hashes in an order-independent way (used for sets).
func (h Hash) Add(o Hash) Hash { return Hash{h[0] + o[0], h[1] + o[1]} }

// Sub removes o from a combination created with Add.
func (h Hash) Sub(o Hash) Hash { return Hash{h[0] - o[0], h[1] - o[1]} }

var (
	seed1 = maphash.MakeSeed()
	seed2 = maphash.MakeSeed()

	typeIDs    sync.Map // reflect.Type -> uint64
	nextTypeID atomic.Uint64

	hasherPool = sync.Pool{New: func() any { return &hasher{} }}
)

func typeID(t reflect.Type) uint64 {
	if v, ok := typeIDs.Load(t); ok {
		return v.(uint64)
	}
	id := nextTypeID.Add(1)
	v, _ := typeIDs.LoadOrStore(t, id)
	return v.(uint64)
}

func digest(b []byte) Hash {
	return Hash{maphash.Bytes(seed1, b), maphash.Bytes(seed2, b)}
}

// HashOf returns the structural fingerprint of v. Maps are hashed
// independently of iteration order, nil and empty maps/slices are equivalent,
// and fields tagged ignore or transient are skipped.
func HashOf(v any) Hash {
	h := hasherPool.Get().(*hasher)
	h.buf = h.buf[:0]
	h.top(v)
	d := digest(h.buf)
	if len(h.path) > 0 {
		clear(h.path)
	}
	hasherPool.Put(h)
	return d
}

// Combine hashes an ordered sequence of hashes.
func Combine(hs ...Hash) Hash {
	buf := make([]byte, 0, 16*len(hs))
	for _, h := range hs {
		buf = binary.LittleEndian.AppendUint64(buf, h[0])
		buf = binary.LittleEndian.AppendUint64(buf, h[1])
	}
	return digest(buf)
}

// Equal reports whether a and b are structurally equal.
func Equal(a, b any) bool {
	return HashOf(a) == HashOf(b)
}

type hasher struct {
	buf  []byte
	path map[ptrKey]struct{}
}

func (h *hasher) u64(x uint64) { h.buf = binary.LittleEndian.AppendUint64(h.buf, x) }
func (h *hasher) b(x byte)     { h.buf = append(h.buf, x) }

func (h *hasher) top(v any) {
	if v == nil {
		h.b(0)
		return
	}
	rv := reflect.ValueOf(v)
	h.b(1)
	h.u64(typeID(rv.Type()))
	h.value(rv)
}

func (h *hasher) value(v reflect.Value) {
	t := v.Type()
	switch t.Kind() {
	case reflect.Bool:
		if v.Bool() {
			h.b(1)
		} else {
			h.b(0)
		}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		h.u64(uint64(v.Int()))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		h.u64(v.Uint())
	case reflect.Float32, reflect.Float64:
		h.u64(math.Float64bits(v.Float()))
	case reflect.Complex64, reflect.Complex128:
		c := v.Complex()
		h.u64(math.Float64bits(real(c)))
		h.u64(math.Float64bits(imag(c)))
	case reflect.String:
		s := v.String()
		h.u64(uint64(len(s)))
		h.buf = append(h.buf, s...)
	case reflect.Pointer:
		if v.IsNil() {
			h.b(0)
			return
		}
		info := getInfo(t.Elem())
		if info.special {
			h.b(2)
			return
		}
		key := ptrKey{v.UnsafePointer(), t}
		if h.path == nil {
			h.path = make(map[ptrKey]struct{})
		}
		if _, cycle := h.path[key]; cycle {
			h.b(3)
			return
		}
		h.path[key] = struct{}{}
		h.b(1)
		h.value(v.Elem())
		delete(h.path, key)
	case reflect.Interface:
		if v.IsNil() {
			h.b(0)
			return
		}
		e := v.Elem()
		h.b(1)
		h.u64(typeID(e.Type()))
		h.value(e)
	case reflect.Struct:
		info := getInfo(t)
		if info.special {
			return
		}
		if info.isTime {
			// time.Time{wall uint64; ext int64; loc *Location}: hash the instant only.
			h.u64(v.Field(0).Uint())
			h.u64(uint64(v.Field(1).Int()))
			return
		}
		for i := range info.fields {
			f := &info.fields[i]
			if f.excluded() {
				continue
			}
			h.value(v.Field(i))
		}
	case reflect.Slice, reflect.Array:
		n := v.Len()
		h.u64(uint64(n))
		if t.Elem().Kind() == reflect.Uint8 && t.Kind() == reflect.Slice {
			h.buf = append(h.buf, unsafe.Slice((*byte)(v.UnsafePointer()), n)...)
			return
		}
		for i := 0; i < n; i++ {
			h.value(v.Index(i))
		}
	case reflect.Map:
		n := v.Len()
		h.u64(uint64(n))
		if n == 0 {
			return
		}
		entries := make([]Hash, 0, n)
		sub := &hasher{path: h.path}
		iter := v.MapRange()
		for iter.Next() {
			sub.buf = sub.buf[:0]
			sub.value(iter.Key())
			sub.value(iter.Value())
			entries = append(entries, digest(sub.buf))
		}
		h.path = sub.path
		sort.Slice(entries, func(i, j int) bool {
			if entries[i][0] != entries[j][0] {
				return entries[i][0] < entries[j][0]
			}
			return entries[i][1] < entries[j][1]
		})
		for _, e := range entries {
			h.u64(e[0])
			h.u64(e[1])
		}
	default:
		// Functions, channels and unsafe pointers do not contribute.
	}
}

// Compare orders two hashes; useful for deterministic sorting.
func (h Hash) Compare(o Hash) int {
	var a, b [16]byte
	binary.BigEndian.PutUint64(a[:8], h[0])
	binary.BigEndian.PutUint64(a[8:], h[1])
	binary.BigEndian.PutUint64(b[:8], o[0])
	binary.BigEndian.PutUint64(b[8:], o[1])
	return bytes.Compare(a[:], b[:])
}
