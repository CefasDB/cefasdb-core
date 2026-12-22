package replication

import (
	"bytes"
	"reflect"
	"strconv"
	"testing"

	pebbledb "github.com/cockroachdb/pebble"
	codec "github.com/hashicorp/go-msgpack/v2/codec"
	hraft "github.com/hashicorp/raft"
)

func TestLogDecoderCompatibility(t *testing.T) {
	t.Parallel()
	for _, size := range []int{128, 256<<10 - 1, 256 << 10, 256<<10 + 1, 1 << 20, 2<<20 + 1} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			t.Parallel()
			checkLogCompatibility(t, size)
		})
	}
}

func checkLogCompatibility(t *testing.T, size int) {
	t.Helper()
	want := hraft.Log{
		Index: 5, Term: 3, Type: hraft.LogCommand,
		Data: bytes.Repeat([]byte{0xab}, size), Extensions: []byte("extension"),
	}
	// Construct an entry with the unmodified codec used by existing logs.
	var legacy []byte
	if err := codec.NewEncoderBytes(&legacy, &codec.MsgpackHandle{}).Encode(&want); err != nil {
		t.Fatal(err)
	}
	raw, err := encodeLog(&want)
	if err != nil || !bytes.Equal(raw, legacy) {
		t.Fatalf("changed log encoding: %v", err)
	}
	var got hraft.Log
	if err := decodeLog(legacy, &got); err != nil {
		t.Fatal(err)
	}
	// GetLog closes the Pebble value before returning to Raft.
	clear(legacy)
	if !reflect.DeepEqual(got, want) {
		t.Fatal("decoded log mismatch or alias")
	}
	if err := decodeLog(raw[:len(raw)-1], &got); err == nil {
		t.Fatal("accepted truncated log")
	}
}

func TestLogStoreMixedEntrySizes(t *testing.T) {
	t.Parallel()
	store := newLogStore(openMemPebble(t), pebbledb.Sync)
	entries := []*hraft.Log{
		{Index: 1, Data: []byte("small")},
		{Index: 2, Data: bytes.Repeat([]byte("large"), 250000)},
		{Index: 3, Data: []byte("end")},
	}
	if err := store.StoreLogs(entries); err != nil {
		t.Fatal(err)
	}
	var got hraft.Log
	for _, want := range entries {
		if err := store.GetLog(want.Index, &got); err != nil {
			t.Fatal(err)
		}
		if got.Index != want.Index || !bytes.Equal(got.Data, want.Data) {
			t.Fatalf("wrong log for %d", want.Index)
		}
	}
}

func BenchmarkDecodeLog(b *testing.B) {
	for _, size := range []int{4 << 10, 256 << 10, 768 << 10, 1<<20 + 1} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			raw, err := encodeLog(&hraft.Log{Index: 42, Term: 3, Data: make([]byte, size)})
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var log hraft.Log
				if err := decodeLog(raw, &log); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
