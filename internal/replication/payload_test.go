package replication

import (
	"bytes"
	"strings"
	"testing"
	"time"

	pebbledb "github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	hraft "github.com/hashicorp/raft"
)

func TestRaftPayloadCompressionRoundTrip(t *testing.T) {
	repr := []byte(strings.Repeat("payload-", 2048))

	encoded, err := encodeRaftPayload(repr, LogCompressionSnappy)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if !bytes.HasPrefix(encoded, raftSnappyPayloadMagic) {
		t.Fatalf("encoded payload is not marked as compressed")
	}
	if len(encoded) >= len(repr) {
		t.Fatalf("encoded length = %d, want less than %d", len(encoded), len(repr))
	}

	decoded, err := decodeRaftPayload(encoded)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !bytes.Equal(decoded, repr) {
		t.Fatalf("decoded payload mismatch")
	}
}

func TestRaftPayloadCompressionKeepsSmallPayloadRaw(t *testing.T) {
	repr := []byte("small payload")

	encoded, err := encodeRaftPayload(repr, LogCompressionSnappy)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if bytes.HasPrefix(encoded, raftSnappyPayloadMagic) {
		t.Fatalf("small payload should not be compressed")
	}
	if !bytes.Equal(encoded, repr) {
		t.Fatalf("small payload changed")
	}
}

func TestRaftPayloadCompressionNoneKeepsPayloadRaw(t *testing.T) {
	repr := []byte(strings.Repeat("payload-", 2048))

	encoded, err := encodeRaftPayload(repr, LogCompressionNone)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if bytes.HasPrefix(encoded, raftSnappyPayloadMagic) {
		t.Fatalf("compression disabled but payload was compressed")
	}
	if !bytes.Equal(encoded, repr) {
		t.Fatalf("raw payload changed")
	}
}

func TestRaftPayloadCompressionSkipsAfterUnhelpfulPayload(t *testing.T) {
	repr := deterministicBytes(4096)
	encoder, err := newRaftPayloadEncoder(Config{
		LogCompression:             LogCompressionSnappy,
		LogCompressionMinBytes:     1024,
		LogCompressionSkipCooldown: time.Second,
	})
	if err != nil {
		t.Fatalf("encoder: %v", err)
	}

	encoded, err := encoder.Encode(repr)
	if err != nil {
		t.Fatalf("encode first: %v", err)
	}
	if bytes.HasPrefix(encoded, raftSnappyPayloadMagic) {
		t.Fatalf("incompressible payload should stay raw")
	}
	if !bytes.Equal(encoded, repr) {
		t.Fatalf("raw payload changed")
	}

	encoded, err = encoder.Encode(repr)
	if err != nil {
		t.Fatalf("encode second: %v", err)
	}
	if bytes.HasPrefix(encoded, raftSnappyPayloadMagic) {
		t.Fatalf("payload should be skipped during cooldown")
	}

	stats := encoder.Stats()
	if stats.RawBytes != uint64(len(repr)*2) || stats.EncodedBytes != uint64(len(repr)*2) {
		t.Fatalf("byte stats = %+v", stats)
	}
	if stats.CompressedPayloads != 0 || stats.RawPayloads != 1 || stats.SkippedPayloads != 1 {
		t.Fatalf("payload stats = %+v", stats)
	}
}

func TestFSMApplyCompressedPayload(t *testing.T) {
	db, err := pebbledb.Open("/test", &pebbledb.Options{FS: vfs.NewMem()})
	if err != nil {
		t.Fatalf("open pebble: %v", err)
	}
	defer db.Close()

	batch := db.NewBatch()
	if err := batch.Set([]byte("cefas/table/T/item/1"), []byte(strings.Repeat("value-", 256)), nil); err != nil {
		t.Fatalf("batch set: %v", err)
	}
	repr := append([]byte(nil), batch.Repr()...)
	if err := batch.Close(); err != nil {
		t.Fatalf("batch close: %v", err)
	}

	encoded, err := encodeRaftPayload(repr, LogCompressionSnappy)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	resp := newFSM(db, nil).Apply(&hraft.Log{Index: 1, Type: hraft.LogCommand, Data: encoded})
	if resp != nil {
		t.Fatalf("apply response = %v", resp)
	}

	got, closer, err := db.Get([]byte("cefas/table/T/item/1"))
	if err != nil {
		t.Fatalf("get applied key: %v", err)
	}
	defer closer.Close()
	if !bytes.Equal(got, []byte(strings.Repeat("value-", 256))) {
		t.Fatalf("applied value mismatch")
	}
}

type recordingApplier struct {
	repr []byte
}

func (r *recordingApplier) ApplyCommittedBatch(repr, _ []byte) error {
	r.repr = append([]byte(nil), repr...)
	return nil
}

func TestFSMApplyUsesCommittedApplier(t *testing.T) {
	db, err := pebbledb.Open("/test", &pebbledb.Options{FS: vfs.NewMem()})
	if err != nil {
		t.Fatalf("open pebble: %v", err)
	}
	defer db.Close()

	batch := db.NewBatch()
	if err := batch.Set([]byte("cefas/table/T/item/2"), []byte("value"), nil); err != nil {
		t.Fatalf("batch set: %v", err)
	}
	repr := append([]byte(nil), batch.Repr()...)
	if err := batch.Close(); err != nil {
		t.Fatalf("batch close: %v", err)
	}
	encoded, err := encodeRaftPayload(repr, LogCompressionSnappy)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	applier := &recordingApplier{}
	resp := newFSM(db, applier).Apply(&hraft.Log{Index: 1, Type: hraft.LogCommand, Data: encoded})
	if resp != nil {
		t.Fatalf("apply response = %v", resp)
	}
	if !bytes.Equal(applier.repr, repr) {
		t.Fatalf("applier repr mismatch")
	}
	if _, closer, err := db.Get([]byte("cefas/table/T/item/2")); err == nil {
		_ = closer.Close()
		t.Fatalf("raw pebble was modified despite committed applier")
	} else if err != pebbledb.ErrNotFound {
		t.Fatalf("get raw key: %v", err)
	}
}

func TestFSMApplyWithPublisherUsesCommittedApplier(t *testing.T) {
	db, err := pebbledb.Open("/test", &pebbledb.Options{FS: vfs.NewMem()})
	if err != nil {
		t.Fatalf("open pebble: %v", err)
	}
	defer db.Close()

	batch := db.NewBatch()
	if err := batch.Set([]byte("cefas/table/T/item/3"), []byte("value"), nil); err != nil {
		t.Fatalf("batch set: %v", err)
	}
	repr := append([]byte(nil), batch.Repr()...)
	if err := batch.Close(); err != nil {
		t.Fatalf("batch close: %v", err)
	}
	encoded, err := encodeRaftPayload(repr, LogCompressionSnappy)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	applier := &recordingApplier{}
	fsm := newFSM(db, applier)
	fsm.AttachPublisher(NewPublisher(8))
	resp := fsm.Apply(&hraft.Log{Index: 1, Type: hraft.LogCommand, Data: encoded})
	if resp != nil {
		t.Fatalf("apply response = %v", resp)
	}
	if !bytes.Equal(applier.repr, repr) {
		t.Fatalf("applier repr mismatch")
	}
	if _, closer, err := db.Get([]byte("cefas/table/T/item/3")); err == nil {
		_ = closer.Close()
		t.Fatalf("raw pebble was modified despite committed applier")
	} else if err != pebbledb.ErrNotFound {
		t.Fatalf("get raw key: %v", err)
	}
}

func deterministicBytes(n int) []byte {
	out := make([]byte, n)
	x := uint64(0x9e3779b97f4a7c15)
	for i := range out {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z ^= z >> 31
		out[i] = byte(z)
	}
	return out
}

func TestRaftPayloadOwnership(t *testing.T) {
	t.Parallel()
	raw := LogCompressionStats{RawPayloads: 2}
	snappy := Config{LogCompression: LogCompressionSnappy}
	fallback := Config{LogCompression: LogCompressionSnappy, LogCompressionMinBytes: 1}
	cooldown := fallback
	cooldown.LogCompressionSkipCooldown = time.Hour
	for _, tc := range []struct {
		name  string
		cfg   Config
		input []byte
		want  LogCompressionStats
	}{
		{"raw", Config{}, []byte("raw"), raw},
		{"small", snappy, []byte("short"), raw},
		{"fallback", fallback, []byte("short"), raw},
		{"snappy", snappy, bytes.Repeat([]byte("large"), 4096), LogCompressionStats{CompressedPayloads: 2}},
		{"cooldown", cooldown, []byte("short"), LogCompressionStats{RawPayloads: 1, SkippedPayloads: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			encoder, err := newRaftPayloadEncoder(tc.cfg)
			if err != nil {
				t.Fatal(err)
			}
			size := checkRaftPayloadOwnership(t, encoder, tc.input, tc.want.CompressedPayloads != 0)
			want := tc.want
			want.RawBytes = 2 * uint64(len(tc.input))
			want.EncodedBytes = 2 * size
			if got := encoder.Stats(); got != want {
				t.Fatalf("stats: got %+v, want %+v", got, want)
			}
		})
	}
}

func checkRaftPayloadOwnership(t *testing.T, encoder *raftPayloadEncoder, original []byte, compressed bool) uint64 {
	t.Helper()
	input := bytes.Clone(original)
	independent, err := encoder.Encode(input)
	if err != nil {
		t.Fatal(err)
	}
	owned, err := encoder.encodeOwned(input)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(independent, owned) || bytes.HasPrefix(owned, raftSnappyPayloadMagic) != compressed {
		t.Fatal("payload format changed")
	}
	if !compressed && &owned[0] != &input[0] {
		t.Fatal("unnecessary copy of owned payload")
	}
	clear(input)
	decoded, err := decodeRaftPayload(independent)
	if err != nil || !bytes.Equal(decoded, original) {
		t.Fatalf("borrowed payload was retained: %v", err)
	}
	return uint64(len(owned))
}
