package replication

import (
	"fmt"
	"testing"

	pebbledb "github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

// openMemPebble returns an in-memory Pebble DB for benchmarks. Memory
// FS keeps the micro-bench numbers focused on the encode / batch merge
// CPU rather than disk variance.
func openMemPebble(tb testing.TB) *pebbledb.DB {
	tb.Helper()
	opts := &pebbledb.Options{FS: vfs.NewMem()}
	d, err := pebbledb.Open("bench", opts)
	if err != nil {
		tb.Fatalf("open mem pebble: %v", err)
	}
	tb.Cleanup(func() { _ = d.Close() })
	return d
}

// makeBatchRepr returns the binary repr of a Pebble batch with one Set
// of the requested value size. Used as the per-Replicate payload that
// applyLoop would coalesce.
func makeBatchRepr(b *testing.B, d *pebbledb.DB, key, value []byte) []byte {
	b.Helper()
	batch := d.NewBatch()
	defer batch.Close()
	if err := batch.Set(key, value, nil); err != nil {
		b.Fatalf("set: %v", err)
	}
	repr := batch.Repr()
	cp := make([]byte, len(repr))
	copy(cp, repr)
	return cp
}

// BenchmarkApplyLoopMergeMicro exercises the production merge and encode
// path with the queue and the writers' original batches already prepared.
func BenchmarkApplyLoopMergeMicro(b *testing.B) {
	const valueSize = 256
	for _, mergeSize := range []int{1, 8, 32, 64, 128} {
		b.Run(fmt.Sprintf("merge=%d", mergeSize), func(b *testing.B) {
			d := openMemPebble(b)
			reqs := make([]*applyReq, mergeSize)
			val := make([]byte, valueSize)
			for i := range reqs {
				key := []byte(fmt.Sprintf("k%08d", i))
				reqs[i] = applyRequest(makeBatchRepr(b, d, key, val))
			}
			enc, err := newRaftPayloadEncoder(Config{})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(valueSize * mergeSize))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				repr, valid := mergeApplyRequests(reqs)
				if len(valid) != mergeSize {
					b.Fatal("unexpected batch rejection")
				}
				if _, err := enc.encodeOwned(repr); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkRaftPayloadEncodeNoCompression isolates the encoder itself
// for the case where compression is disabled (the default in the bench
// config and in tests).
func BenchmarkRaftPayloadEncodeNoCompression(b *testing.B) {
	const size = 4096
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte(i)
	}
	enc, err := newRaftPayloadEncoder(Config{LogCompression: "none"})
	if err != nil {
		b.Fatalf("encoder: %v", err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(size))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := enc.Encode(payload); err != nil {
			b.Fatalf("encode: %v", err)
		}
	}
}

func BenchmarkRaftPayloadEncodeSnappy(b *testing.B) {
	const size = 4096
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte(i)
	}
	enc, err := newRaftPayloadEncoder(Config{LogCompression: "snappy"})
	if err != nil {
		b.Fatalf("encoder: %v", err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(size))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := enc.Encode(payload); err != nil {
			b.Fatalf("encode: %v", err)
		}
	}
}
