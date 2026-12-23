package auth

import (
	"context"
	"crypto/subtle"

	"google.golang.org/grpc/metadata"
)

// peerTokenHeader is the gRPC header of a PeerToken.
const peerTokenHeader = "x-cefas-peer-token"

// PeerToken is a secret that the nodes of a cluster share: a node sends it with each call to
// another one. They cannot use the tokens of clients, for much of what they do no client
// has asked for.
type PeerToken string

// GetRequestMetadata makes the token gRPC credentials.
func (t PeerToken) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{peerTokenHeader: string(t)}, nil
}

// RequireTransportSecurity makes the token gRPC credentials. The port can be without TLS, as
// it can be for the tokens of clients.
func (PeerToken) RequireTransportSecurity() bool { return false }

// In reports whether a call came with the token.
func (t PeerToken) In(md metadata.MD) bool {
	got := md.Get(peerTokenHeader)
	return t != "" && len(got) == 1 && subtle.ConstantTimeCompare([]byte(got[0]), []byte(t)) == 1
}
