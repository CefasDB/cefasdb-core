package catalog

import (
	"encoding/binary"
	"slices"
	"testing"

	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

func clockChange(clock uint64) pebble.KeyChange {
	return pebble.KeyChange{Key: storage.KeyCatalogClock(), Value: binary.BigEndian.AppendUint64(nil, clock)}
}

// TestStaleDescriptors: what the catalog could not read comes back to those that it has to
// read, whose clock is that of the last change. That can be an older one, if the store went
// back.
func TestStaleDescriptors(t *testing.T) {
	change := func(clock uint64, keys ...string) (all []pebble.KeyChange) {
		for _, key := range keys {
			all = append(all, pebble.KeyChange{Key: []byte(key)})
		}
		return append(all, clockChange(clock))
	}
	for _, since := range []uint64{0, 3, 7} {
		var s stale
		s.add(change(5, "a", "b"))
		keys, clock, all := s.take()
		if len(keys) != 2 || clock != 5 || all || s.some.Load() {
			t.Errorf("take returns %q, %d, %v", keys, clock, all)
		}
		want, names := uint64(5), []string{"b"}
		if since > 0 {
			s.add(change(since, "c"))
			want, names = since, []string{"c", "b"}
		}
		s.again(keys[1:], clock)
		if !s.some.Load() {
			t.Error("there is something to read")
		}
		keys, clock, all = s.take()
		if got := slices.Collect(func(yield func(string) bool) {
			for _, key := range keys {
				if !yield(string(key)) {
					return
				}
			}
		}); !slices.Equal(got, names) || clock != want || all {
			t.Errorf("after a change at %d, take returns %q, %d, %v; want %q, %d", since, got, clock, all, names, want)
		}
	}
}

// TestClockOfTheStore: a catalog knows the changes that its store has, not a later one that
// the store had when it told of it. If the store has more, their keys come next.
func TestClockOfTheStore(t *testing.T) {
	db, err := pebble.Open(pebble.Options{Path: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	c, err := New(db)
	if err != nil {
		t.Fatal(err)
	}
	c.Follow()
	if err := c.Create(types.TableDescriptor{Name: "a", KeySchema: types.KeySchema{PK: "id"}}); err != nil {
		t.Fatal(err)
	}
	stored := c.Clock()
	if stored == 0 {
		t.Fatal("the change has no clock")
	}
	for _, told := range []uint64{stored + 1, stored, stored - 1} {
		c.stale.add([]pebble.KeyChange{{Key: storage.KeyCatalog("a")}, clockChange(told)})
		if got, want := c.Clock(), min(told, stored); got != want {
			t.Errorf("the store has the changes up to %d and told of %d, and the clock is %d, want %d", stored, told, got, want)
		}
	}
}
