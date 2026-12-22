package sql_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/CefasDb/cefasdb/pkg/types"
)

// LIMIT caps the rows a SELECT returns. It must not hide matches that
// sit further down the partition.
func TestSelectAppliesLimitLast(t *testing.T) {
	_, cat, ex := newSQL(t)
	if err := cat.Create(types.TableDescriptor{
		Name:      "events",
		KeySchema: types.KeySchema{PK: "user_id", SK: "ts"},
		GSIs: []types.GSIDescriptor{
			{Name: "by_region", KeySchema: types.KeySchema{PK: "region", SK: "ts"}},
		},
	}); err != nil {
		t.Fatalf("create table: %v", err)
	}
	// 30 rows; only the last 10 are late.
	for i := 1; i <= 30; i++ {
		status := "open"
		if i > 20 {
			status = "late"
		}
		mustExec(t, ex, cat, fmt.Sprintf(
			"INSERT INTO events (user_id, ts, region, status) VALUES ('alice', '%03d', 'sa', '%s')", i, status))
	}

	for _, tc := range []struct {
		name, query, want string
	}{
		{"no filter", "SELECT ts FROM events WHERE user_id = 'alice' LIMIT 3", "001 002 003"},
		{"filter", "SELECT ts FROM events WHERE user_id = 'alice' AND status = 'late' LIMIT 3", "021 022 023"},
		{"filter in a sort key range", "SELECT ts FROM events WHERE user_id = 'alice' AND ts >= '005' AND status = 'late' LIMIT 3", "021 022 023"},
		{"filter on an index", "SELECT ts FROM events USE INDEX (by_region) WHERE region = 'sa' AND status = 'late' LIMIT 3", "021 022 023"},
		{"fewer matches than the limit", "SELECT ts FROM events WHERE user_id = 'alice' AND ts < '023' AND status = 'late' LIMIT 3", "021 022"},
		{"descending", "SELECT ts FROM events WHERE user_id = 'alice' ORDER BY ts DESC LIMIT 3", "030 029 028"},
		{"filter, descending", "SELECT ts FROM events WHERE user_id = 'alice' AND status = 'open' ORDER BY ts DESC LIMIT 3", "020 019 018"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got []string
			for _, row := range mustExec(t, ex, cat, tc.query).Rows {
				got = append(got, row["ts"].S)
			}
			if strings.Join(got, " ") != tc.want {
				t.Fatalf("got %v, want %s", got, tc.want)
			}
		})
	}

	for query, want := range map[string]int{
		"SELECT COUNT(*) FROM events WHERE user_id = 'alice' AND status = 'late'":         10,
		"SELECT COUNT(*) FROM events WHERE user_id = 'alice' AND status = 'late' LIMIT 3": 3,
	} {
		if got := mustExec(t, ex, cat, query).AffectedRows; got != want {
			t.Errorf("%s = %d, want %d", query, got, want)
		}
	}
}
