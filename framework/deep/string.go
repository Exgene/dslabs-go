package deep

import (
	"cmp"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
)

var stringerType = reflect.TypeOf((*fmt.Stringer)(nil)).Elem()
var errorType = reflect.TypeOf((*error)(nil)).Elem()

// String renders v in a readable, deterministic form similar to Lombok's
// toString: TypeName(field=value, ...). Map entries are sorted, nested
// pointers are followed, and types implementing fmt.Stringer use their own
// String method.
func String(v any) string {
	if v == nil {
		return "nil"
	}
	var sb strings.Builder
	s := stringer{sb: &sb}
	rv := reflect.ValueOf(v)
	s.value(rv)
	return sb.String()
}

type stringer struct {
	sb   *strings.Builder
	path map[ptrKey]struct{}
}

func (s *stringer) w(str string) { s.sb.WriteString(str) }

// value renders v. v is never read-only: struct fields are always accessed
// through field(), which strips the restriction.
func (s *stringer) value(v reflect.Value) {
	t := v.Type()
	if t.Kind() != reflect.Interface && (t.Implements(stringerType) || t.Implements(errorType)) {
		if t.Kind() == reflect.Pointer && v.IsNil() {
			s.w("nil")
			return
		}
		if t.Implements(errorType) {
			s.w(v.Interface().(error).Error())
		} else {
			s.w(v.Interface().(fmt.Stringer).String())
		}
		return
	}

	switch t.Kind() {
	case reflect.String:
		s.w(v.String())
	case reflect.Bool:
		s.w(strconv.FormatBool(v.Bool()))
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		s.w(strconv.FormatInt(v.Int(), 10))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		s.w(strconv.FormatUint(v.Uint(), 10))
	case reflect.Float32, reflect.Float64:
		s.w(strconv.FormatFloat(v.Float(), 'g', -1, 64))
	case reflect.Pointer:
		if v.IsNil() {
			s.w("nil")
			return
		}
		key := ptrKey{v.UnsafePointer(), t}
		if s.path == nil {
			s.path = make(map[ptrKey]struct{})
		}
		if _, cycle := s.path[key]; cycle {
			s.w("<cycle>")
			return
		}
		s.path[key] = struct{}{}
		s.value(v.Elem())
		delete(s.path, key)
	case reflect.Interface:
		if v.IsNil() {
			s.w("nil")
			return
		}
		s.value(v.Elem())
	case reflect.Struct:
		info := getInfo(t)
		if info.special {
			return
		}
		name := shortTypeName(t.Name())
		if name == "" {
			name = "struct"
		}
		s.w(name)
		s.w("(")
		s.fields(addressable(v), info, new(bool))
		s.w(")")
	case reflect.Slice, reflect.Array:
		if t.Kind() == reflect.Slice && v.IsNil() {
			s.w("[]")
			return
		}
		s.w("[")
		for i := range v.Len() {
			if i > 0 {
				s.w(", ")
			}
			s.value(v.Index(i))
		}
		s.w("]")
	case reflect.Map:
		type entry struct{ k, v string }
		entries := make([]entry, 0, v.Len())
		iter := v.MapRange()
		for iter.Next() {
			var kb, vb strings.Builder
			ks := stringer{sb: &kb, path: s.path}
			ks.value(iter.Key())
			vs := stringer{sb: &vb, path: s.path}
			if iter.Value().Type().Size() == 0 && iter.Value().Kind() == reflect.Struct {
				// Set-like map (map[T]struct{}); render keys only.
				entries = append(entries, entry{kb.String(), ""})
				continue
			}
			vs.value(iter.Value())
			entries = append(entries, entry{kb.String(), vb.String()})
		}
		slices.SortFunc(entries, func(a, b entry) int { return cmp.Compare(a.k, b.k) })
		s.w("{")
		for i, e := range entries {
			if i > 0 {
				s.w(", ")
			}
			s.w(e.k)
			if e.v != "" {
				s.w("=")
				s.w(e.v)
			}
		}
		s.w("}")
	case reflect.Func, reflect.Chan, reflect.UnsafePointer:
		if v.IsNil() {
			s.w("nil")
		} else {
			s.w("<" + t.Kind().String() + ">")
		}
	default:
		s.w(fmt.Sprint(v.Interface()))
	}
}

// fields writes the struct's fields; embedded structs are flattened.
func (s *stringer) fields(v reflect.Value, info *typeInfo, wrote *bool) {
	for i := range info.fields {
		f := &info.fields[i]
		if f.excluded() || f.flags&flagHide != 0 {
			continue
		}
		fv := field(v, f)
		if f.flags&flagOmitEmpty != 0 && isEmpty(fv) {
			continue
		}
		ft := getInfo(f.typ)
		if ft.special {
			continue
		}
		if f.embedded && f.typ.Kind() == reflect.Struct && !f.typ.Implements(stringerType) {
			s.fields(fv, ft, wrote)
			continue
		}
		if *wrote {
			s.w(", ")
		}
		*wrote = true
		s.w(lowerFirst(f.name))
		s.w("=")
		s.value(fv)
	}
}

func isEmpty(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Map, reflect.Slice, reflect.String, reflect.Array:
		return v.Len() == 0
	case reflect.Pointer, reflect.Interface, reflect.Func, reflect.Chan:
		return v.IsNil()
	default:
		return v.IsZero()
	}
}

func lowerFirst(s string) string {
	if s == "" {
		return s
	}
	return strings.ToLower(s[:1]) + s[1:]
}

// shortTypeName strips package paths from the type arguments of a generic
// type's name: "Box[example.com/pkg.T]" becomes "Box[T]".
func shortTypeName(name string) string {
	i := strings.IndexByte(name, '[')
	if i < 0 {
		return name
	}
	var sb strings.Builder
	sb.WriteString(name[:i])
	start := i
	for j := i; j < len(name); j++ {
		switch name[j] {
		case '[', ']', ',', ' ', '*':
			seg := name[start:j]
			if k := strings.LastIndexByte(seg, '.'); k >= 0 {
				seg = seg[k+1:]
			} else if k := strings.LastIndexByte(seg, '/'); k >= 0 {
				seg = seg[k+1:]
			}
			if start > i {
				sb.WriteString(seg)
			}
			sb.WriteByte(name[j])
			start = j + 1
		}
	}
	sb.WriteString(name[start:])
	return sb.String()
}
