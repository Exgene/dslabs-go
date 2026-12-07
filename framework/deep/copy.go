package deep

import "reflect"

// Copy returns a deep copy of v. Pointers, maps, slices and interfaces are
// followed and copied; aliasing between pointers is preserved within a single
// call. Functions and channels are shared. Fields tagged `dslabs:"transient"`
// and synchronization primitives are zeroed in the copy.
func Copy[T any](v T) T {
	src := reflect.ValueOf(&v).Elem()
	dst := reflect.New(src.Type()).Elem()
	c := copier{}
	c.copyInto(dst, src)
	return *(dst.Addr().Interface().(*T))
}

// CopyValue is the untyped version of Copy.
func CopyValue(v any) any {
	if v == nil {
		return nil
	}
	return Copy(v)
}

type copier struct {
	memo map[ptrKey]reflect.Value
}

// copyInto copies src into dst. dst must be settable; src must not carry the
// read-only flag of a value reached through an unexported field.
func (c *copier) copyInto(dst, src reflect.Value) {
	t := src.Type()
	info := getInfo(t)
	if info.special {
		return
	}
	if info.plain {
		dst.Set(src)
		return
	}

	switch t.Kind() {
	case reflect.Pointer:
		if src.IsNil() {
			return
		}
		key := ptrKey{src.UnsafePointer(), t}
		if p, ok := c.memo[key]; ok {
			dst.Set(p)
			return
		}
		np := reflect.New(t.Elem())
		if c.memo == nil {
			c.memo = make(map[ptrKey]reflect.Value)
		}
		c.memo[key] = np
		c.copyInto(np.Elem(), src.Elem())
		dst.Set(np)

	case reflect.Interface:
		if src.IsNil() {
			return
		}
		dst.Set(c.copyValue(src.Elem()))

	case reflect.Struct:
		src = addressable(src)
		for i := range info.fields {
			f := &info.fields[i]
			if f.flags&flagTransient != 0 {
				continue
			}
			c.copyInto(field(dst, f), field(src, f))
		}

	case reflect.Slice:
		if src.IsNil() {
			return
		}
		n := src.Len()
		ns := reflect.MakeSlice(t, n, n)
		if getInfo(t.Elem()).plain {
			reflect.Copy(ns, src)
		} else {
			for i := 0; i < n; i++ {
				c.copyInto(ns.Index(i), src.Index(i))
			}
		}
		dst.Set(ns)

	case reflect.Array:
		for i := 0; i < src.Len(); i++ {
			c.copyInto(dst.Index(i), src.Index(i))
		}

	case reflect.Map:
		if src.IsNil() {
			return
		}
		nm := reflect.MakeMapWithSize(t, src.Len())
		iter := src.MapRange()
		for iter.Next() {
			nm.SetMapIndex(c.copyValue(iter.Key()), c.copyValue(iter.Value()))
		}
		dst.Set(nm)

	default:
		dst.Set(src)
	}
}

func (c *copier) copyValue(v reflect.Value) reflect.Value {
	nv := reflect.New(v.Type()).Elem()
	c.copyInto(nv, v)
	return nv
}
