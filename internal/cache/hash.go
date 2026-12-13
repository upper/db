package cache

import (
	"fmt"

	"github.com/segmentio/fasthash/fnv1a"
)

const (
	hashTypeInt uint64 = 1 << iota
	hashTypeSignedInt
	hashTypeBool
	hashTypeString
	hashTypeHashable
	hashTypeNil
)

type hasher struct {
	t uint64
	v interface{}
}

func (h *hasher) Hash() uint64 {
	return NewHash(h.t, h.v)
}

func NewHashable(t uint64, v interface{}) Hashable {
	return &hasher{t: t, v: v}
}

func InitHash(t uint64) uint64 {
	return fnv1a.AddUint64(fnv1a.Init64, t)
}

func NewHash(t uint64, in ...interface{}) uint64 {
	return AddToHash(InitHash(t), in...)
}

func AddToHash(h uint64, in ...interface{}) uint64 {
	for i := range in {
		if in[i] == nil {
			continue
		}
		h = addToHash(h, in[i])
	}
	return h
}

func addToHash(h uint64, in interface{}) uint64 {
	switch v := in.(type) {
	case uint64:
		return addIntegerToHash(h, v)
	case uint32:
		return addIntegerToHash(h, v)
	case uint16:
		return addIntegerToHash(h, v)
	case uint8:
		return addIntegerToHash(h, v)
	case uint:
		return addIntegerToHash(h, v)

	case int64:
		return addIntegerToHash(h, v)
	case int32:
		return addIntegerToHash(h, v)
	case int16:
		return addIntegerToHash(h, v)
	case int8:
		return addIntegerToHash(h, v)
	case int:
		return addIntegerToHash(h, v)

	case bool:
		h = fnv1a.AddUint64(h, hashTypeBool)
		if v {
			return fnv1a.AddUint64(h, 1)
		}
		return fnv1a.AddUint64(h, 2)
	case string:
		return fnv1a.AddString64(fnv1a.AddUint64(h, hashTypeString), v)
	case Hashable:
		if in == nil {
			panic(fmt.Sprintf("could not hash nil element %T", in))
		}
		return fnv1a.AddUint64(fnv1a.AddUint64(h, hashTypeHashable), v.Hash())
	case nil:
		return fnv1a.AddUint64(fnv1a.AddUint64(h, hashTypeNil), 0)
	default:
		panic(fmt.Sprintf("unsupported value type %T", in))
	}
}

func addIntegerToHash[T int | int8 | int16 | int32 | int64 | uint | uint8 | uint16 | uint32 | uint64](h uint64, v T) uint64 {
	if v < 0 {
		// Negate at the original width to preserve the encoding of signed minima.
		return fnv1a.AddUint64(fnv1a.AddUint64(h, hashTypeSignedInt), uint64(-v))
	}
	return fnv1a.AddUint64(fnv1a.AddUint64(h, hashTypeInt), uint64(v))
}
