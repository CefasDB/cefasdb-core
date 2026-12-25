package server

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/CefasDb/cefasdb/internal/auth"
	"github.com/CefasDb/cefasdb/internal/cluster"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// TestBuildGRPCOpts_NoTLS_NoValidator verifies the happy "plaintext,
// unauthenticated" path: no TLS material, no validator. The service-
// level interceptor still gets wired (always-on for #489), so we
// expect the two interceptor-chain options, besides the one that
// lets the other nodes check that a connection is alive.
func TestBuildGRPCOpts_NoTLS_NoValidator(t *testing.T) {
	opts, err := BuildGRPCOpts(nil, "", "", "", "", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(opts) != 4 {
		t.Fatalf("expected 4 options (keepalive, waiting for handlers, chain unary + stream), got %d", len(opts))
	}
}

// TestBuildGRPCOpts_TLSMissingKey rejects half-configured TLS.
func TestBuildGRPCOpts_TLSMissingKey(t *testing.T) {
	if _, err := BuildGRPCOpts(nil, "", "cert.pem", "", "", nil); err == nil {
		t.Fatalf("expected error when key path is empty")
	}
	if _, err := BuildGRPCOpts(nil, "", "", "key.pem", "", nil); err == nil {
		t.Fatalf("expected error when cert path is empty")
	}
}

// TestBuildGRPCOpts_InvalidCertPath surfaces filesystem errors from the
// underlying tls loader.
func TestBuildGRPCOpts_InvalidCertPath(t *testing.T) {
	dir := t.TempDir()
	bogus := filepath.Join(dir, "missing.pem")
	if _, err := BuildGRPCOpts(nil, "", bogus, bogus, "", nil); err == nil {
		t.Fatalf("expected error for missing cert/key files")
	}
}

// TestBuildGRPCOpts_TLS exercises the single-TLS code path with a
// freshly-generated self-signed cert. It guards against regressions in
// the cert-loading / option-assembly section.
func TestBuildGRPCOpts_TLS(t *testing.T) {
	certPath, keyPath := writeSelfSignedCert(t)
	opts, err := BuildGRPCOpts(nil, "", certPath, keyPath, "", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(opts) != 5 {
		t.Fatalf("expected 5 options (keepalive, waiting for handlers, Creds + 2 interceptor chains), got %d", len(opts))
	}
}

// TestBuildGRPCOpts_MTLS exercises the mTLS branch, reusing the same
// cert as the client CA bundle to keep the test hermetic.
func TestBuildGRPCOpts_MTLS(t *testing.T) {
	certPath, keyPath := writeSelfSignedCert(t)
	opts, err := BuildGRPCOpts(nil, "", certPath, keyPath, certPath, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(opts) != 5 {
		t.Fatalf("expected 5 options (keepalive, waiting for handlers, Creds + 2 interceptor chains), got %d", len(opts))
	}
}

// TestBuildGRPCOpts_MTLS_BadCABundle rejects a non-PEM CA bundle.
func TestBuildGRPCOpts_MTLS_BadCABundle(t *testing.T) {
	certPath, keyPath := writeSelfSignedCert(t)
	dir := t.TempDir()
	bad := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(bad, []byte("not a pem block"), 0o600); err != nil {
		t.Fatalf("write bad ca: %v", err)
	}
	if _, err := BuildGRPCOpts(nil, "", certPath, keyPath, bad, nil); err == nil {
		t.Fatalf("expected error for non-PEM ca bundle")
	}
}

// TestPeerDialOptions calls a node as another one with the same settings does.
func TestPeerDialOptions(t *testing.T) {
	cert, key := writeSelfSignedCert(t)
	otherCert, otherKey := writeSelfSignedCert(t)
	type settings struct {
		peers         auth.PeerToken
		cert, key, ca string
	}
	for name, c := range map[string]struct {
		node, caller settings
		want         codes.Code
	}{
		"neither TLS nor a token": {settings{}, settings{}, codes.Unimplemented},
		"a token":                 {settings{peers: "secret"}, settings{peers: "secret"}, codes.Unimplemented},
		"TLS on both sides":       {settings{"secret", cert, key, cert}, settings{"secret", cert, key, cert}, codes.Unimplemented},
		"no token":                {settings{"secret", cert, key, cert}, settings{"", cert, key, cert}, codes.Unauthenticated},
		"no TLS":                  {settings{"secret", cert, key, cert}, settings{peers: "secret"}, codes.Unavailable},
		"a node of others":        {settings{"secret", cert, key, cert}, settings{"secret", otherCert, otherKey, cert}, codes.Unavailable},
		"calls to others":         {settings{"secret", cert, key, cert}, settings{"secret", cert, key, otherCert}, codes.Unavailable},
		"a CA nobody knows":       {settings{"secret", cert, key, ""}, settings{"secret", cert, key, ""}, codes.Unavailable},
	} {
		t.Run(name, func(t *testing.T) {
			var validator *auth.Validator
			if c.node.peers != "" {
				keys := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, `{"keys":[]}`) }))
				defer keys.Close()
				var err error
				if validator, err = auth.NewValidator(auth.Config{JwksURL: keys.URL, Issuer: "i", Audience: "a"}); err != nil {
					t.Fatal(err)
				}
			}
			opts, err := BuildGRPCOpts(validator, c.node.peers, c.node.cert, c.node.key, c.node.ca, nil)
			if err != nil {
				t.Fatal(err)
			}
			srv := grpc.NewServer(opts...)
			cefaspb.RegisterReplicaServer(srv, cefaspb.UnimplementedReplicaServer{})
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			go func() { _ = srv.Serve(ln) }()
			defer srv.Stop()

			dial, err := PeerDialOptions(c.caller.peers, c.caller.cert, c.caller.key, c.caller.ca)
			if err != nil {
				t.Fatal(err)
			}
			conn, err := grpc.NewClient(ln.Addr().String(), dial...)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if _, err := cefaspb.NewReplicaClient(conn).ReadPart(ctx, &cefaspb.ReadPartRequest{}); status.Code(err) != c.want {
				t.Errorf("the call ends with %v, want %v", err, c.want)
			}
		})
	}
	if _, err := PeerDialOptions("", cert, "", ""); err == nil {
		t.Error("a certificate without a key is accepted")
	}
}

type slowReplica struct {
	cefaspb.UnimplementedReplicaServer
}

func (slowReplica) ChangePart(context.Context, *cefaspb.ChangePartRequest) (*cefaspb.ChangePartResponse, error) {
	time.Sleep(time.Hour)
	return &cefaspb.ChangePartResponse{Rows: 1}, nil
}

// TestCallsBetweenNodesTakeLong: a node can say nothing for a long time, as while it builds a
// view. The other one checks all the time that the connection is alive, and the server must
// not close it for that.
func TestCallsBetweenNodesTakeLong(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts, err := BuildGRPCOpts(nil, "", "", "", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		srv, ln := grpc.NewServer(opts...), bufconn.Listen(1<<20)
		cefaspb.RegisterReplicaServer(srv, slowReplica{})
		go func() { _ = srv.Serve(ln) }()
		defer srv.Stop()
		mgr, err := cluster.Open(t.Context(), cluster.Config{Root: t.TempDir(), Shards: 1, SelfID: "n1",
			PeerGRPCAddrs: map[string]string{"n2": "passthrough:///n2"},
			PeerDialOptions: []grpc.DialOption{
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) }),
			}})
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()
		for _, err := range mgr.EachPeer(t.Context(), func(ctx context.Context, peer *grpc.ClientConn) error {
			resp, err := cefaspb.NewReplicaClient(peer).ChangePart(ctx, &cefaspb.ChangePartRequest{})
			if err == nil && resp.GetRows() != 1 {
				err = fmt.Errorf("the answer is %v", resp)
			}
			return err
		}) {
			if err != nil {
				t.Error(err)
			}
		}
	})
}

// writeSelfSignedCert produces a minimal self-signed ECDSA cert/key
// pair under t.TempDir and returns their paths.
func writeSelfSignedCert(t *testing.T) (string, string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "cefas-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}

	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	return certPath, keyPath
}
