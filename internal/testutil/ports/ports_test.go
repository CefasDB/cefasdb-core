package ports

import (
	"fmt"
	"net"
	"sync"
	"testing"
)

// TestFree runs tests that need more ports than there are, but not at the same time.
func TestFree(t *testing.T) {
	for round := range 3 {
		t.Run(fmt.Sprint(round), func(t *testing.T) {
			var users sync.Map
			for i := range 15 {
				t.Run(fmt.Sprint(i), func(t *testing.T) {
					t.Parallel()
					for range 10 {
						addr := Free(t)
						if _, used := users.LoadOrStore(addr, true); used {
							t.Errorf("two tests have %s", addr)
						}
						t.Cleanup(func() { users.Delete(addr) })
						l, err := net.Listen("tcp", addr)
						if err != nil {
							t.Fatal(err)
						}
						_ = l.Close()
					}
				})
			}
		})
	}
}
