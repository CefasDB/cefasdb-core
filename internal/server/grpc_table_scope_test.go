package server_test

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/auth"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

func createTableAs(ctx context.Context, stub cefaspb.CefasClient, name string) error {
	_, err := stub.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: &cefaspb.TableDescriptor{
		Name: name, KeySchema: &cefaspb.KeySchema{Pk: "id"},
	}})
	return err
}

func TestGRPCTableScopesRestrictByTableName(t *testing.T) {
	m := newMockJWKS(t)
	conn, cleanup := startSecuredFixture(t, m)
	defer cleanup()
	stub := cefaspb.NewCefasClient(conn)

	scoped := withBearer(context.Background(), m.token(t, []string{
		auth.TableScope(auth.ScopeTableCreate, "foo"),
		auth.TableScope(auth.ScopeTableDescribe, "foo"),
		auth.TableScope(auth.ScopeTableDrop, "foo"),
	}))
	if err := createTableAs(scoped, stub, "foo"); err != nil {
		t.Fatalf("create foo with cefas:table:create:foo: %v", err)
	}
	if err := createTableAs(scoped, stub, "bar"); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("create bar with cefas:table:create:foo: err = %v, want PermissionDenied", err)
	}
	if _, err := stub.DescribeTable(scoped, &cefaspb.DescribeTableRequest{Name: "foo"}); err != nil {
		t.Fatalf("describe foo: %v", err)
	}
	if _, err := stub.UpdateTimeToLive(scoped, &cefaspb.UpdateTimeToLiveRequest{
		TableName:               "bar",
		TimeToLiveSpecification: &cefaspb.TimeToLiveSpecification{AttributeName: "exp", Enabled: true},
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("UpdateTimeToLive bar: err = %v, want PermissionDenied", err)
	}

	for _, scope := range []string{auth.ScopeTableCreate, auth.WildcardScope(auth.ScopeTableCreate)} {
		ctx := withBearer(context.Background(), m.token(t, []string{scope}))
		name := "any_" + map[bool]string{true: "bare", false: "wild"}[scope == auth.ScopeTableCreate]
		if err := createTableAs(ctx, stub, name); err != nil {
			t.Fatalf("create %s with %s: %v", name, scope, err)
		}
	}

	if _, err := stub.DescribeTable(scoped, &cefaspb.DescribeTableRequest{Name: "any_bare"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("describe any_bare with foo scopes: err = %v, want PermissionDenied", err)
	}
	if _, err := stub.DropTable(scoped, &cefaspb.DropTableRequest{Name: "any_bare"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("drop any_bare with foo scopes: err = %v, want PermissionDenied", err)
	}
	if _, err := stub.DropTable(scoped, &cefaspb.DropTableRequest{Name: "foo"}); err != nil {
		t.Fatalf("drop foo: %v", err)
	}
}
