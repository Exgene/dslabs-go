// Package deep implements the reflection-based value operations the DSLabs
// framework relies on: deep copying (the Go analogue of Java serialization
// cloning), structural hashing and equality (the analogue of equals/hashCode),
// readable string rendering and approximate memory size.
//
// Struct fields can be annotated with a `dslabs` struct tag holding a
// comma-separated list of flags:
//
//   - ignore:    the field is copied but excluded from hashing, equality and
//     string rendering (like a field left out of Lombok's @EqualsAndHashCode).
//   - transient: the field is zeroed in copies and excluded from hashing,
//     equality and string rendering (like a Java transient field).
//   - hide:      the field is only excluded from string rendering.
//   - omitempty: the field is left out of string rendering when it is empty.
//
// Values of the sync package's types (Mutex, RWMutex, Cond, WaitGroup, Once)
// and of types implementing Skipped are never copied (copies get the zero
// value) and never hashed.
package deep

import (
	"reflect"
	"strings"
	"sync"
	"time"
	"unsafe"
)

// declaresSkipped reports whether t itself (not an embedded field whose
// method is promoted to t) implements Skipped.
func declaresSkipped(t reflect.Type) bool {
	if t.Kind() == reflect.Interface || !reflect.PointerTo(t).Implements(skippedType) {
		return false
	}
	if t.Kind() == reflect.Struct {
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			if f.Anonymous && (f.Type.Implements(skippedType) || reflect.PointerTo(f.Type).Implements(skippedType)) {
				return false
			}
		}
	}
	return true
}

// Skipped is implemented (with a pointer receiver) by types that should be
// treated like synchronization primitives: zeroed when copied and left out of
// hashing, equality and string rendering.
type Skipped interface {
	DSLabsSkipDeep()
}

type fieldFlags uint8

const (
	flagIgnore fieldFlags = 1 << iota
	flagTransient
	flagHide
	flagOmitEmpty
)

type fieldInfo struct {
	name     string
	offset   uintptr
	typ      reflect.Type
	flags    fieldFlags
	embedded bool
}

func (f *fieldInfo) excluded() bool {
	return f.flags&(flagIgnore|flagTransient) != 0
}

type typeInfo struct {
	// plain types are copied correctly by a plain assignment.
	plain bool
	// special types are zeroed on copy and skipped when hashing.
	special bool
	isTime  bool
	fields  []fieldInfo
}

var (
	infoCache   sync.Map // reflect.Type -> *typeInfo
	skippedType = reflect.TypeOf((*Skipped)(nil)).Elem()
	timeType    = reflect.TypeOf(time.Time{})
	specialSync = map[reflect.Type]bool{
		reflect.TypeOf(sync.Mutex{}):     true,
		reflect.TypeOf(sync.RWMutex{}):   true,
		reflect.TypeOf(sync.Cond{}):      true,
		reflect.TypeOf(sync.WaitGroup{}): true,
		reflect.TypeOf(sync.Once{}):      true,
	}
)

func parseTag(tag string) fieldFlags {
	var f fieldFlags
	for _, part := range strings.Split(tag, ",") {
		switch strings.TrimSpace(part) {
		case "ignore", "-":
			f |= flagIgnore
		case "transient":
			f |= flagTransient
		case "hide":
			f |= flagHide
		case "omitempty":
			f |= flagOmitEmpty
		}
	}
	return f
}

func getInfo(t reflect.Type) *typeInfo {
	if v, ok := infoCache.Load(t); ok {
		return v.(*typeInfo)
	}
	// Build the info completely before publishing it, so that concurrent
	// readers never see a partially built entry. buildInfo only recurses
	// into the field types of structs and the element types of arrays, which
	// cannot contain the type itself, so the recursion terminates.
	info := &typeInfo{}
	buildInfo(t, info)
	actual, _ := infoCache.LoadOrStore(t, info)
	return actual.(*typeInfo)
}

func buildInfo(t reflect.Type, info *typeInfo) {
	if specialSync[t] || declaresSkipped(t) {
		info.special = true
		return
	}
	if t == timeType {
		info.isTime = true
		info.plain = true
		return
	}
	switch t.Kind() {
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64, reflect.Complex64, reflect.Complex128, reflect.String,
		reflect.Func, reflect.Chan, reflect.UnsafePointer:
		info.plain = true
	case reflect.Array:
		info.plain = getInfo(t.Elem()).plain
	case reflect.Struct:
		plain := true
		for i := 0; i < t.NumField(); i++ {
			sf := t.Field(i)
			fi := fieldInfo{
				name:     sf.Name,
				offset:   sf.Offset,
				typ:      sf.Type,
				flags:    parseTag(sf.Tag.Get("dslabs")),
				embedded: sf.Anonymous,
			}
			info.fields = append(info.fields, fi)
			ft := getInfo(sf.Type)
			if fi.flags&flagTransient != 0 || ft.special || !ft.plain {
				plain = false
			}
		}
		info.plain = plain
	default:
		info.plain = false
	}
}

// field returns a settable, unrestricted view of a field of the addressable
// struct value v, even if the field is unexported.
func field(v reflect.Value, f *fieldInfo) reflect.Value {
	return reflect.NewAt(f.typ, unsafe.Add(unsafe.Pointer(v.UnsafeAddr()), f.offset)).Elem()
}

// addressable returns v if it is addressable, or an addressable copy of it.
// v must not have been obtained through an unexported field.
func addressable(v reflect.Value) reflect.Value {
	if v.CanAddr() {
		return v
	}
	nv := reflect.New(v.Type()).Elem()
	nv.Set(v)
	return nv
}

type ptrKey struct {
	p unsafe.Pointer
	t reflect.Type
}
