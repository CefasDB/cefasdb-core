package server

import (
	"context"
	"errors"
	"strings"

	identitymw "github.com/codecompany/identity-middleware/pkg/identitymiddleware"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/auth"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// AuthInterceptor returns gRPC unary and stream interceptors that
// authenticate the bearer token on every non-public method. Public
// methods (typically the cluster status and the SDK reflection probe)
// are listed in `skipMethods` by full gRPC path, e.g.
// "/cefas.v1.Cefas/ClusterStatus".
//
// On successful authentication the request context carries the same
// *identitymw.Claims the HTTP middleware uses, so the gRPC handlers
// call the shared auth.RequireAnyScope path with no special casing.
//
// The methods of the service Replica are for the other nodes, and check no
// scopes. If the nodes share a token, only a call with that can use them.
func AuthInterceptor(v *auth.Validator, peers auth.PeerToken, skipMethods map[string]bool) (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	if v == nil {
		// Dev mode: identity routines short-circuit. Returning nil
		// interceptors lets the gRPC server skip the middleware
		// layer entirely.
		return nil, nil
	}
	authn := func(ctx context.Context, method string) (context.Context, error) {
		if skipMethods[method] {
			return ctx, nil
		}
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "missing metadata")
		}
		if peers != "" && strings.HasPrefix(method, "/"+cefaspb.Replica_ServiceDesc.ServiceName+"/") {
			if peers.In(md) {
				return ctx, nil
			}
			return nil, status.Error(codes.Unauthenticated, "this method is for the nodes of the cluster, with the same identity.peerToken")
		}
		token, err := extractBearerFromMD(md)
		if err != nil {
			return nil, err
		}
		claims, err := v.ValidateToken(token)
		if err != nil {
			return nil, status.Error(codes.Unauthenticated, err.Error())
		}
		return identitymw.WithClaims(ctx, claims), nil
	}

	unary := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		newCtx, err := authn(ctx, info.FullMethod)
		if err != nil {
			return nil, err
		}
		return handler(newCtx, req)
	}
	stream := func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		newCtx, err := authn(ss.Context(), info.FullMethod)
		if err != nil {
			return err
		}
		return handler(srv, &wrappedStream{ServerStream: ss, ctx: newCtx})
	}
	return unary, stream
}

// wrappedStream replaces the embedded context so downstream handlers
// see the authenticated claims when calling stream.Context().
type wrappedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedStream) Context() context.Context { return w.ctx }

// ServiceLevelInterceptor resolves the request's service level
// (header → claim → default) and attaches it to ctx via
// auth.WithServiceLevel. Wired unconditionally — workload
// prioritization needs the tag whether or not auth is enabled.
// Phase 1 of #498 will use the cached tag to pick a per-SL lane;
// Phase 1 of #496 only attaches it for observability.
func ServiceLevelInterceptor() (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	unary := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ctx = auth.WithServiceLevel(ctx, ResolveServiceLevel(ctx))
		return handler(ctx, req)
	}
	stream := func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		ctx := auth.WithServiceLevel(ss.Context(), ResolveServiceLevel(ss.Context()))
		return handler(srv, &wrappedStream{ServerStream: ss, ctx: ctx})
	}
	return unary, stream
}

// SLQuotaInterceptor admits requests through the per-SL quota
// controller (#499). Runs after ServiceLevelInterceptor so the
// SL tag is already attached to ctx; on rejection returns
// codes.ResourceExhausted with the offending SL name in the
// message.
//
// A nil controller short-circuits to a no-op pass-through.
func SLQuotaInterceptor(quota *SLQuotaController) (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	unary := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if quota == nil {
			return handler(ctx, req)
		}
		sl := auth.ServiceLevelFromContext(ctx)
		release, err := quota.Begin(sl)
		if err != nil {
			return nil, mapQuotaErr(sl, err)
		}
		defer release()
		return handler(ctx, req)
	}
	stream := func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if quota == nil {
			return handler(srv, ss)
		}
		sl := auth.ServiceLevelFromContext(ss.Context())
		release, err := quota.Begin(sl)
		if err != nil {
			return mapQuotaErr(sl, err)
		}
		defer release()
		return handler(srv, ss)
	}
	return unary, stream
}

func mapQuotaErr(sl string, err error) error {
	if errors.Is(err, ErrSLPaused) {
		return status.Errorf(codes.Unavailable, "service level %s is paused", sl)
	}
	return status.Errorf(codes.ResourceExhausted, "service level %s rate cap exceeded", sl)
}

func extractBearerFromMD(md metadata.MD) (string, error) {
	auths := md.Get("authorization")
	if len(auths) == 0 {
		return "", status.Error(codes.Unauthenticated, "missing bearer token")
	}
	const prefix = "bearer "
	authz := strings.TrimSpace(auths[0])
	if len(authz) <= len(prefix) || !strings.EqualFold(authz[:len(prefix)], prefix) {
		return "", status.Error(codes.Unauthenticated, "invalid Authorization header")
	}
	return strings.TrimSpace(authz[len(prefix):]), nil
}

// requireScope enforces a single required scope inside a handler. It
// short-circuits to nil when no claims are attached (dev mode).
func requireScope(ctx context.Context, scope string) error {
	return requireAnyScope(ctx, scope)
}

// requireTableScope checks a table-administration scope for one table:
// the bare scope, its table-scoped form or its wildcard (auth.TableScopes).
func requireTableScope(ctx context.Context, base string, tables ...string) error {
	for _, table := range tables {
		if err := requireAnyScope(ctx, auth.TableScopes(base, table)...); err != nil {
			return err
		}
	}
	return nil
}

func requireAnyScope(ctx context.Context, scopes ...string) error {
	claims, ok := identitymw.ClaimsFromContext(ctx)
	if !ok {
		// No identity wired (dev mode). Permit.
		return nil
	}
	if auth.HasAnyScope(claims, scopes...) {
		return nil
	}
	return status.Error(codes.PermissionDenied, "missing required scope")
}
