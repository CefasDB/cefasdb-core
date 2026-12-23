package auth

import (
	"context"
	"testing"

	"google.golang.org/grpc/metadata"
)

func TestPeerToken(t *testing.T) {
	const token = PeerToken("a secret")
	sent, err := token.GetRequestMetadata(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		token PeerToken
		md    metadata.MD
		want  bool
	}{
		"the same":            {token, metadata.New(sent), true},
		"none":                {token, metadata.MD{}, false},
		"another one":         {"another secret", metadata.New(sent), false},
		"the beginning":       {"a secret and more", metadata.New(sent), false},
		"two of them":         {token, metadata.Join(metadata.New(sent), metadata.New(sent)), false},
		"none is set":         {"", metadata.New(sent), false},
		"none is set or sent": {"", metadata.Pairs(peerTokenHeader, ""), false},
	} {
		if got := c.token.In(c.md); got != c.want {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
	}
}
