package cache

import (
	"math"
	"testing"

	"github.com/segmentio/fasthash/fnv1a"
	"github.com/stretchr/testify/require"
)

type hashableUint uint64

func (value hashableUint) Hash() uint64 { return uint64(value) }

func TestAddToHashEncodings(t *testing.T) {
	initial := InitHash(42)
	minInt := int(math.MinInt)
	cases := []struct {
		name    string
		input   interface{}
		tag     uint64
		encoded uint64
	}{
		{"uint", uint(8), hashTypeInt, 8},
		{"uint8", uint8(8), hashTypeInt, 8},
		{"uint16", uint16(8), hashTypeInt, 8},
		{"uint32", uint32(8), hashTypeInt, 8},
		{"uint64", uint64(math.MaxUint64), hashTypeInt, math.MaxUint64},
		{"int", int(8), hashTypeInt, 8},
		{"int8", int8(8), hashTypeInt, 8},
		{"int16", int16(8), hashTypeInt, 8},
		{"int32", int32(8), hashTypeInt, 8},
		{"int64", int64(8), hashTypeInt, 8},
		{"zero", int8(0), hashTypeInt, 0},
		{"negative", int16(-8), hashTypeSignedInt, 8},
		{"min int", minInt, hashTypeSignedInt, uint64(minInt)},
		{"min int8", int8(math.MinInt8), hashTypeSignedInt, 0xffffffffffffff80},
		{"min int16", int16(math.MinInt16), hashTypeSignedInt, 0xffffffffffff8000},
		{"min int32", int32(math.MinInt32), hashTypeSignedInt, 0xffffffff80000000},
		{"min int64", int64(math.MinInt64), hashTypeSignedInt, 0x8000000000000000},
		{"true", true, hashTypeBool, 1},
		{"false", false, hashTypeBool, 2},
		{"hashable", hashableUint(8), hashTypeHashable, 8},
		{"nil", nil, hashTypeNil, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := fnv1a.AddUint64(fnv1a.AddUint64(initial, tc.tag), tc.encoded)
			require.Equal(t, want, addToHash(initial, tc.input))
		})
	}

	const message = "type-tagged string"
	want := fnv1a.AddString64(fnv1a.AddUint64(initial, hashTypeString), message)
	require.Equal(t, want, AddToHash(initial, nil, message, nil))
}

func TestAddToHashPanics(t *testing.T) {
	initial := InitHash(42)
	require.PanicsWithValue(t, "unsupported value type uintptr", func() {
		addToHash(initial, uintptr(8))
	})
	require.Panics(t, func() {
		addToHash(initial, (*hasher)(nil))
	})
}

func TestAddToHashAllocations(t *testing.T) {
	inputs := []interface{}{
		uint(8), uint8(8), uint16(8), uint32(8), uint64(math.MaxUint64),
		int(8), int8(math.MinInt8), int16(-8), int32(-8), int64(-8),
		true, false, "hash input", hashableUint(8), nil,
	}
	allocs := testing.AllocsPerRun(100, func() {
		AddToHash(InitHash(42), inputs...)
	})
	require.Zero(t, allocs)
}
