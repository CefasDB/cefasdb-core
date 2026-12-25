package server_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/server"
	"github.com/CefasDb/cefasdb/internal/auth"
	"github.com/CefasDb/cefasdb/internal/catalog"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// mockJWKS exposes an RSA public key as JWKS for the gRPC interceptor
// to validate tokens against.
type mockJWKS struct {
	server *httptest.Server
	priv   *rsa.PrivateKey
	kid    string
}

func newMockJWKS(t testing.TB) *mockJWKS {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa: %v", err)
	}
	kid := "grpc-test-kid"
	pub := priv.Public().(*rsa.PublicKey)
	body := map[string]any{"keys": []map[string]any{{
		"kty": "RSA", "alg": "RS256", "use": "sig", "kid": kid,
		"n": base64.RawURLEncoding.EncodeToString(pub.N.Bytes()),
		"e": base64.RawURLEncoding.EncodeToString([]byte{0x01, 0x00, 0x01}),
	}}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(srv.Close)
	return &mockJWKS{server: srv, priv: priv, kid: kid}
}

func (m *mockJWKS) token(t testing.TB, scopes []string) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"sub":   "grpc-user",
		"iss":   "grpc-issuer",
		"aud":   "grpc-aud",
		"iat":   time.Now().Unix(),
		"exp":   time.Now().Add(5 * time.Minute).Unix(),
		"scope": strings.Join(scopes, " "),
	})
	tok.Header["kid"] = m.kid
	s, err := tok.SignedString(m.priv)
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	return s
}

func startSecuredFixture(t *testing.T, m *mockJWKS) (*grpc.ClientConn, func()) {
	t.Helper()
	return startSecuredNode(t, m, "")
}

func startSecuredNode(t *testing.T, m *mockJWKS, peers auth.PeerToken) (*grpc.ClientConn, func()) {
	t.Helper()
	v, err := auth.NewValidator(auth.Config{
		JwksURL:   m.server.URL,
		Issuer:    "grpc-issuer",
		Audience:  "grpc-aud",
		ClockSkew: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("validator: %v", err)
	}
	dir := t.TempDir()
	db, err := pebble.Open(pebble.Options{Path: dir})
	if err != nil {
		t.Fatalf("storage: %v", err)
	}
	cat, _ := catalog.New(db)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	skip := map[string]bool{"/cefas.v1.Cefas/ClusterStatus": true}
	unary, stream := server.AuthInterceptor(v, peers, skip)
	gsrv := grpc.NewServer(grpc.UnaryInterceptor(unary), grpc.StreamInterceptor(stream))
	node := server.NewGRPCServer(db, cat, nil)
	cefaspb.RegisterCefasServer(gsrv, node)
	cefaspb.RegisterReplicaServer(gsrv, node)
	go func() { _ = gsrv.Serve(ln) }()

	conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	cleanup := func() {
		_ = conn.Close()
		gsrv.GracefulStop()
		_ = db.Close()
	}
	return conn, cleanup
}

func withBearer(ctx context.Context, token string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
}

// TestCallsOfOtherNodes: the methods for the other nodes check no scopes. If the nodes share a
// token, a client must not get at them, and that token must open nothing else.
func TestCallsOfOtherNodes(t *testing.T) {
	const secret = auth.PeerToken("the secret of the nodes")
	m := newMockJWKS(t)
	client := grpc.PerRPCCredentials(clientToken(m.token(t, []string{"cefas:cluster:admin"})))
	replica := func(conn *grpc.ClientConn, opts ...grpc.CallOption) error {
		_, err := cefaspb.NewReplicaClient(conn).ReadPart(context.Background(), &cefaspb.ReadPartRequest{}, opts...)
		return err
	}
	stream := func(conn *grpc.ClientConn, opts ...grpc.CallOption) error {
		rows, err := cefaspb.NewReplicaClient(conn).ScanShard(context.Background(), &cefaspb.ScanShardRequest{Table: "t"}, opts...)
		if err == nil {
			_, err = rows.Recv()
		}
		return err
	}
	tables := func(conn *grpc.ClientConn, opts ...grpc.CallOption) error {
		_, err := cefaspb.NewCefasClient(conn).ListTables(context.Background(), &cefaspb.ListTablesRequest{}, opts...)
		return err
	}
	for name, c := range map[string]struct {
		peers auth.PeerToken // of the node that is called
		call  func(*grpc.ClientConn, ...grpc.CallOption) error
		creds []grpc.CallOption
		let   bool
	}{
		"a node":                     {secret, replica, []grpc.CallOption{grpc.PerRPCCredentials(secret)}, true},
		"a node, stream":             {secret, stream, []grpc.CallOption{grpc.PerRPCCredentials(secret)}, true},
		"a node with another secret": {secret, replica, []grpc.CallOption{grpc.PerRPCCredentials(auth.PeerToken("another one"))}, false},
		"a client":                   {secret, replica, []grpc.CallOption{client}, false},
		"a client, stream":           {secret, stream, []grpc.CallOption{client}, false},
		"nobody":                     {secret, replica, nil, false},
		"nobody, stream":             {secret, stream, nil, false},
		"a node as a client":         {secret, tables, []grpc.CallOption{grpc.PerRPCCredentials(secret)}, false},
		"no secret, a node":          {"", replica, []grpc.CallOption{grpc.PerRPCCredentials(secret)}, false},
		"no secret, a client":        {"", replica, []grpc.CallOption{client}, true}, // as it was before there was one
	} {
		conn, cleanup := startSecuredNode(t, m, c.peers)
		err := c.call(conn, c.creds...)
		if err == nil {
			t.Errorf("%s: the call works, but there is no cluster", name)
		}
		if let := status.Code(err) != codes.Unauthenticated; let != c.let {
			t.Errorf("%s: %v, want that it gets in: %v", name, err, c.let)
		}
		cleanup()
	}
}

type clientToken string

func (t clientToken) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + string(t)}, nil
}

func (clientToken) RequireTransportSecurity() bool { return false }

func TestGRPCAuthMissingTokenRejects(t *testing.T) {
	m := newMockJWKS(t)
	conn, cleanup := startSecuredFixture(t, m)
	defer cleanup()
	stub := cefaspb.NewCefasClient(conn)

	_, err := stub.PutItem(context.Background(), &cefaspb.PutItemRequest{Table: "x"})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("want Unauthenticated, got %v", err)
	}
}

func TestGRPCAuthInvalidTokenRejects(t *testing.T) {
	m := newMockJWKS(t)
	conn, cleanup := startSecuredFixture(t, m)
	defer cleanup()
	stub := cefaspb.NewCefasClient(conn)

	ctx := withBearer(context.Background(), "not.a.real.token")
	_, err := stub.PutItem(ctx, &cefaspb.PutItemRequest{Table: "x"})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("want Unauthenticated, got %v", err)
	}
}

func TestGRPCAuthValidTokenWrongScopeRejected(t *testing.T) {
	m := newMockJWKS(t)
	conn, cleanup := startSecuredFixture(t, m)
	defer cleanup()
	stub := cefaspb.NewCefasClient(conn)

	tok := m.token(t, []string{"unrelated:scope"})
	ctx := withBearer(context.Background(), tok)
	_, err := stub.CreateTable(ctx, &cefaspb.CreateTableRequest{
		Descriptor_: &cefaspb.TableDescriptor{
			Name:      "t",
			KeySchema: &cefaspb.KeySchema{Pk: "id"},
		},
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("want PermissionDenied, got %v", err)
	}
}

func TestGRPCAuthValidTokenCorrectScopeAllowed(t *testing.T) {
	m := newMockJWKS(t)
	conn, cleanup := startSecuredFixture(t, m)
	defer cleanup()
	stub := cefaspb.NewCefasClient(conn)

	tok := m.token(t, []string{
		auth.ScopeTableCreate,
		auth.WildcardScope(auth.ScopeItemWrite),
		auth.WildcardScope(auth.ScopeItemRead),
	})
	ctx := withBearer(context.Background(), tok)

	if _, err := stub.CreateTable(ctx, &cefaspb.CreateTableRequest{
		Descriptor_: &cefaspb.TableDescriptor{
			Name:      "events",
			KeySchema: &cefaspb.KeySchema{Pk: "id"},
		},
	}); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := stub.PutItem(ctx, &cefaspb.PutItemRequest{
		Table: "events",
		Item: map[string]*cefaspb.AttributeValue{
			"id": {Value: &cefaspb.AttributeValue_S{S: "k1"}},
			"v":  {Value: &cefaspb.AttributeValue_S{S: "hello"}},
		},
	}); err != nil {
		t.Fatalf("put: %v", err)
	}
	resp, err := stub.GetItem(ctx, &cefaspb.GetItemRequest{
		Table: "events",
		Key: map[string]*cefaspb.AttributeValue{
			"id": {Value: &cefaspb.AttributeValue_S{S: "k1"}},
		},
	})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if !resp.GetFound() || resp.GetItem()["v"].GetS() != "hello" {
		t.Fatalf("unexpected item: %+v", resp)
	}
}

func TestGRPCAuthPublicMethodBypass(t *testing.T) {
	m := newMockJWKS(t)
	conn, cleanup := startSecuredFixture(t, m)
	defer cleanup()
	stub := cefaspb.NewCefasClient(conn)
	// No token attached — ClusterStatus is in the skip set, must work.
	resp, err := stub.ClusterStatus(context.Background(), &cefaspb.ClusterStatusRequest{})
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if resp.GetMode() != "single-node" {
		t.Fatalf("mode = %q", resp.GetMode())
	}
}
