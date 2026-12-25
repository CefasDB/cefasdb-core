// Package server hosts bootstrap helpers shared by the cefasdb
// binary. Its purpose is to keep cmd/cefasdb/main.go small by
// holding pure, testable builders for server-side wiring (gRPC, TLS,
// interceptors).
package server

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/CefasDb/cefasdb/internal/auth"
	"github.com/CefasDb/cefasdb/internal/cluster"
	apiserver "github.com/CefasDb/cefasdb/internal/server"
)

// BuildGRPCOpts assembles ServerOptions for the gRPC server: auth
// interceptors (if a validator is configured) + TLS / mTLS credentials
// when cert paths are supplied. quota may be nil — when non-nil it
// is wired into the chain after ServiceLevelInterceptor so per-SL
// caps (#499) can short-circuit before handlers run. peers is the
// token that the other nodes send, if they have one.
//
// With these options Stop waits for the requests that it cancels: see StopGRPC.
func BuildGRPCOpts(v *auth.Validator, peers auth.PeerToken, certPath, keyPath, caBundle string, quota *apiserver.SLQuotaController) ([]grpc.ServerOption, error) {
	opts := []grpc.ServerOption{cluster.AllowPings(), grpc.WaitForHandlers(true)}

	tlsCfg, err := tlsConfig(certPath, keyPath, caBundle)
	if err != nil {
		return nil, err
	}
	if tlsCfg != nil {
		opts = append(opts, grpc.Creds(credentials.NewTLS(tlsCfg)))
	}

	// Workload prioritization (#489): tag every request with the
	// resolved service level. Runs in dev mode too so handlers can
	// observe the tag without auth enabled.
	slUnary, slStream := apiserver.ServiceLevelInterceptor()
	unaryChain := []grpc.UnaryServerInterceptor{slUnary}
	streamChain := []grpc.StreamServerInterceptor{slStream}

	if quota != nil {
		qUnary, qStream := apiserver.SLQuotaInterceptor(quota)
		unaryChain = append(unaryChain, qUnary)
		streamChain = append(streamChain, qStream)
	}

	if v != nil {
		// Reflection probe stays available without a token so
		// `grpcurl -plaintext localhost:9090 list` works in dev.
		skip := map[string]bool{
			"/grpc.reflection.v1.ServerReflection/ServerReflectionInfo":      true,
			"/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo": true,
			"/cefas.v1.Cefas/ClusterStatus":                                  true,
		}
		authUnary, authStream := apiserver.AuthInterceptor(v, peers, skip)
		if authUnary != nil {
			unaryChain = append(unaryChain, authUnary)
		}
		if authStream != nil {
			streamChain = append(streamChain, authStream)
		}
	}

	opts = append(opts, grpc.ChainUnaryInterceptor(unaryChain...))
	opts = append(opts, grpc.ChainStreamInterceptor(streamChain...))
	return opts, nil
}

// PeerDialOptions returns the options for calls to the other nodes. Their
// gRPC ports have the same settings as the one of this node: without a CA
// bundle, the CA of their certificates must be one of the system.
func PeerDialOptions(peers auth.PeerToken, certPath, keyPath, caBundle string) ([]grpc.DialOption, error) {
	tlsCfg, err := tlsConfig(certPath, keyPath, caBundle)
	if err != nil {
		return nil, err
	}
	creds := insecure.NewCredentials()
	if tlsCfg != nil {
		creds = credentials.NewTLS(tlsCfg)
	}
	opts := []grpc.DialOption{grpc.WithTransportCredentials(creds)}
	if peers != "" {
		opts = append(opts, grpc.WithPerRPCCredentials(peers))
	}
	return opts, nil
}

// tlsConfig returns nil without a certificate. With a CA bundle, both sides
// of a connection need a certificate of one of its CAs.
func tlsConfig(certPath, keyPath, caBundle string) (*tls.Config, error) {
	if certPath == "" && keyPath == "" {
		return nil, nil
	}
	if certPath == "" || keyPath == "" {
		return nil, fmt.Errorf("both -tls-cert and -tls-key must be set together")
	}
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return nil, fmt.Errorf("load tls cert: %w", err)
	}
	cfg := &tls.Config{Certificates: []tls.Certificate{cert}}
	if caBundle != "" {
		caPEM, err := os.ReadFile(caBundle)
		if err != nil {
			return nil, fmt.Errorf("read mtls ca: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, fmt.Errorf("mtls ca bundle has no PEM certs")
		}
		cfg.ClientCAs, cfg.RootCAs = pool, pool
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return cfg, nil
}
