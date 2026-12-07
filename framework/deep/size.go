package deep

import (
	"reflect"
)

// Size returns an estimate, in bytes, of the memory reachable from v
// (including v itself). Shared pointers are counted once. It is the analogue
// of measuring the serialized size of an object in the Java framework and is
// used by tests that check old state is garbage collected.
func Size(v any) int64 {
	if v == nil {
		return 0
	}
	s := sizer{seen: make(map[ptrKey]struct{})}
	rv := reflect.ValueOf(v)
	return int64(rv.Type().Size()) + s.extra(rv)
}

type sizer struct {
	seen map[ptrKey]struct{}
}

// extra returns the size of memory reachable from v, excluding v's own
// shallow size.
func (s *sizer) extra(v reflect.Value) int64 {
	t := v.Type()
	switch t.Kind() {
	case reflect.String:
		return int64(v.Len())
	case reflect.Pointer:
		if v.IsNil() {
			return 0
		}
		key := ptrKey{v.UnsafePointer(), t}
		if _, ok := s.seen[key]; ok {
			return 0
		}
		s.seen[key] = struct{}{}
		if getInfo(t.Elem()).special {
			return int64(t.Elem().Size())
		}
		return int64(t.Elem().Size()) + s.extra(v.Elem())
	case reflect.Interface:
		if v.IsNil() {
			return 0
		}
		e := v.Elem()
		if e.Kind() == reflect.Pointer || e.Kind() == reflect.Map || e.Kind() == reflect.Slice {
			return s.extra(e)
		}
		return int64(e.Type().Size()) + s.extra(e)
	case reflect.Struct:
		info := getInfo(t)
		if info.special || info.isTime {
			return 0
		}
		var total int64
		for i := range info.fields {
			f := &info.fields[i]
			if f.flags&flagTransient != 0 {
				continue
			}
			total += s.extra(v.Field(i))
		}
		return total
	case reflect.Slice:
		if v.IsNil() {
			return 0
		}
		key := ptrKey{v.UnsafePointer(), t}
		if _, ok := s.seen[key]; ok {
			return 0
		}
		s.seen[key] = struct{}{}
		total := int64(v.Cap()) * int64(t.Elem().Size())
		if !getInfo(t.Elem()).plain || t.Elem().Kind() == reflect.String {
			for i := 0; i < v.Len(); i++ {
				total += s.extra(v.Index(i))
			}
		}
		return total
	case reflect.Array:
		var total int64
		for i := 0; i < v.Len(); i++ {
			total += s.extra(v.Index(i))
		}
		return total
	case reflect.Map:
		if v.IsNil() {
			return 0
		}
		key := ptrKey{v.UnsafePointer(), t}
		if _, ok := s.seen[key]; ok {
			return 0
		}
		s.seen[key] = struct{}{}
		entry := int64(t.Key().Size() + t.Elem().Size() + 1)
		total := int64(48) + int64(v.Len())*entry*3/2
		iter := v.MapRange()
		for iter.Next() {
			total += s.extra(iter.Key()) + s.extra(iter.Value())
		}
		return total
	default:
		return 0
	}
}
