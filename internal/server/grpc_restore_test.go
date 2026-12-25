package server_test

import (
	"context"
	"strings"
	"testing"

	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRestoreTableFromBackupRoundTrips(t *testing.T) {
	stub, cleanup := startUnsecuredFixture(t)
	defer cleanup()
	ctx := context.Background()
	createTable(t, stub, "Users")
	for _, id := range []string{"u1", "u2", "u3"} {
		putString(t, stub, "Users", id, id+"-v")
	}

	if _, err := stub.CreateBackup(ctx, &cefaspb.CreateBackupRequest{Name: "snap"}); err != nil {
		t.Fatalf("backup: %v", err)
	}

	// Mutate the live table to prove restore reads from the backup, not
	// the current state.
	putString(t, stub, "Users", "u1", "mutated")

	resp, err := stub.RestoreTableFromBackup(ctx, &cefaspb.RestoreTableFromBackupRequest{
		BackupName:      "snap",
		SourceTableName: "Users",
		TargetTableName: "Users_restored",
	})
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if resp.GetTargetTableName() != "Users_restored" {
		t.Fatalf("target = %q", resp.GetTargetTableName())
	}
	if resp.GetRowsCopied() != 3 {
		t.Fatalf("rows copied = %d, want 3", resp.GetRowsCopied())
	}

	// The restored row reflects the backup, not the post-backup mutation.
	got, err := stub.GetItem(ctx, &cefaspb.GetItemRequest{
		Table: "Users_restored",
		Key: map[string]*cefaspb.AttributeValue{
			"id": {Value: &cefaspb.AttributeValue_S{S: "u1"}},
		},
	})
	if err != nil {
		t.Fatalf("get restored: %v", err)
	}
	if got.GetItem()["v"].GetS() != "u1-v" {
		t.Fatalf("restored v = %q, want u1-v", got.GetItem()["v"].GetS())
	}
}

func TestRestoreTableFromBackupUnknownBackup(t *testing.T) {
	stub, cleanup := startUnsecuredFixture(t)
	defer cleanup()
	ctx := context.Background()
	createTable(t, stub, "T")
	_, err := stub.RestoreTableFromBackup(ctx, &cefaspb.RestoreTableFromBackupRequest{
		BackupName:      "ghost",
		SourceTableName: "T",
		TargetTableName: "T2",
	})
	if err == nil {
		t.Fatal("expected error for unknown backup")
	}
}

func TestRestoreTableFromBackupDryRunDoesNotCreateTarget(t *testing.T) {
	stub, cleanup := startUnsecuredFixture(t)
	defer cleanup()
	ctx := context.Background()
	createTable(t, stub, "Users")
	for _, id := range []string{"u1", "u2", "u3"} {
		putString(t, stub, "Users", id, id+"-v")
	}
	if _, err := stub.CreateBackup(ctx, &cefaspb.CreateBackupRequest{Name: "snap"}); err != nil {
		t.Fatalf("backup: %v", err)
	}

	resp, err := stub.RestoreTableFromBackup(ctx, &cefaspb.RestoreTableFromBackupRequest{
		BackupName:      "snap",
		SourceTableName: "Users",
		TargetTableName: "Users_restored",
		DryRun:          true,
	})
	if err != nil {
		t.Fatalf("dry-run restore: %v", err)
	}
	if !resp.GetDryRun() || resp.GetRowsCopied() != 3 {
		t.Fatalf("dry-run response = %+v", resp)
	}
	if resp.GetSourceTableStats().GetRows() != 3 || resp.GetSourceTableStats().GetChecksum() == "" {
		t.Fatalf("source stats = %+v", resp.GetSourceTableStats())
	}
	if resp.GetManifestStatus() != "ok" || resp.GetManifestVersion() != 1 {
		t.Fatalf("manifest = version %d status %q", resp.GetManifestVersion(), resp.GetManifestStatus())
	}
	_, err = stub.DescribeTable(ctx, &cefaspb.DescribeTableRequest{Name: "Users_restored"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("dry-run target describe err = %v, want NotFound", err)
	}
}

func TestRestoreTableFromBackupMissingSourceTable(t *testing.T) {
	stub, cleanup := startUnsecuredFixture(t)
	defer cleanup()
	ctx := context.Background()
	createTable(t, stub, "Users")
	if _, err := stub.CreateBackup(ctx, &cefaspb.CreateBackupRequest{Name: "snap"}); err != nil {
		t.Fatalf("backup: %v", err)
	}
	_, err := stub.RestoreTableFromBackup(ctx, &cefaspb.RestoreTableFromBackupRequest{
		BackupName:      "snap",
		SourceTableName: "Missing",
		TargetTableName: "Missing_restored",
		DryRun:          true,
	})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("missing source code = %v, want NotFound: %v", status.Code(err), err)
	}
}

func TestRestoreTableFromBackupDuplicateTarget(t *testing.T) {
	stub, cleanup := startUnsecuredFixture(t)
	defer cleanup()
	ctx := context.Background()
	createTable(t, stub, "T")
	createTable(t, stub, "T2") // pre-existing target — register should reject
	if _, err := stub.CreateBackup(ctx, &cefaspb.CreateBackupRequest{Name: "snap"}); err != nil {
		t.Fatalf("backup: %v", err)
	}
	_, err := stub.RestoreTableFromBackup(ctx, &cefaspb.RestoreTableFromBackupRequest{
		BackupName:      "snap",
		SourceTableName: "T",
		TargetTableName: "T2",
	})
	if err == nil {
		t.Fatal("expected error for duplicate target")
	}
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("duplicate target code = %v, want AlreadyExists: %v", status.Code(err), err)
	}
}

// TestRestoreKeepsTheKeys restores a table of an earlier version, where 1 and 1.0 are two sort
// keys, and one of this version, where they are one.
func TestRestoreKeepsTheKeys(t *testing.T) {
	ctx := context.Background()
	c := newTestCluster(t, 0, 0, 0, false)
	n := c.nodes[0]
	if err := n.cat.Create(types.TableDescriptor{Name: "old", KeySchema: types.KeySchema{PK: "id", SK: "at"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := n.server.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: &cefaspb.TableDescriptor{Name: "new", KeySchema: &cefaspb.KeySchema{Pk: "id", Sk: "at"}}}); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"old", "new"} {
		for _, at := range []string{"9", "10", "1", "1.0"} {
			if _, err := n.server.PutItem(ctx, &cefaspb.PutItemRequest{Table: table, Item: pbItem{"id": pbString("a"), "at": attrPB(num(at))}}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := n.server.CreateBackup(ctx, &cefaspb.CreateBackupRequest{Name: "b"}); err != nil {
		t.Fatal(err)
	}
	restores := map[string]func(source, target string) error{
		"gRPC": func(source, target string) error {
			_, err := n.server.RestoreTableFromBackup(ctx, &cefaspb.RestoreTableFromBackupRequest{BackupName: "b", SourceTableName: source, TargetTableName: target})
			return err
		},
		"HTTP": func(source, target string) error {
			return post(n.http, "/v1/RestoreTableFromBackup", toJSON(map[string]any{"backupName": "b", "sourceTableName": source, "targetTableName": target}), nil)
		},
	}
	for api, restore := range restores {
		for source, want := range map[string]string{"old": "1 1.0 10 9", "new": "1.0 9 10"} {
			table := source + "_by_" + api
			if err := restore(source, table); err != nil {
				t.Fatalf("%s of %s: %v", api, source, err)
			}
			desc, err := n.server.DescribeTable(ctx, &cefaspb.DescribeTableRequest{Name: table})
			if got := desc.GetDescriptor_().GetKeySchema().GetOrdered(); err != nil || got != (source == "new") {
				t.Errorf("the keys of %s are ordered: %v (%v)", table, got, err)
			}
			items, err := n.query(modelQuery{table: table, pk: str("a")}, cefaspb.Consistency_CONSISTENCY_STRONG)
			var rows []string
			for _, item := range items {
				rows = append(rows, item["at"].N)
			}
			if got := strings.Join(rows, " "); got != want || err != nil {
				t.Errorf("%s has the rows %s (%v), want %s", table, got, err, want)
			}
		}
	}
}
