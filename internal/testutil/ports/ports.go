// Package ports gives tests addresses for servers that start later, or again.
package ports

import (
	"fmt"
	"math/rand/v2"
	"net"
	"sync"
	"testing"
)

// The system takes ports above these for connections, and for servers that do not ask for a
// certain one. So it could give the port of a server that is down to somebody else.
const (
	first  = 10000
	blocks = 110
	size   = 200
)

var (
	mu    sync.Mutex
	block net.Listener // on the first port of a block that no other test process uses then
	base  int
	last  int
	taken = map[int]bool{}
)

// Free returns an address of this host. Until the test ends, no other test gets it, not even
// while nobody listens on it.
func Free(t testing.TB) string {
	t.Helper()
	mu.Lock()
	defer mu.Unlock()
	for _, i := range rand.Perm(blocks) {
		if block != nil {
			break
		}
		base = first + i*size
		block, _ = net.Listen("tcp", address(base))
	}
	for range size - 1 {
		last = last%(size-1) + 1
		port := base + last
		if taken[port] {
			continue
		}
		l, err := net.Listen("tcp", address(port))
		if err != nil {
			continue
		}
		_ = l.Close()
		taken[port] = true
		t.Cleanup(func() {
			mu.Lock()
			defer mu.Unlock()
			delete(taken, port)
		})
		return address(port)
	}
	t.Fatal("no port is free")
	return ""
}

func address(port int) string { return fmt.Sprintf("127.0.0.1:%d", port) }
