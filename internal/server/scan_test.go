package server_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/pkg/encoding/ddbjson"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// TestScansTellRowsApart scans rows that differ only in a key, which can be a binary value: no
// node may take two of them for one that it got from two shards.
func TestScansTellRowsApart(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, topology := range map[string]struct{ nodes, shards, replicationFactor int }{
		"one store": {0, 0, 0}, "one node": {1, 4, 0}, "four nodes with a shard or two": {4, 5, 2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := newTestCluster(t, topology.nodes, topology.shards, topology.replicationFactor, false)
			for table, keys := range map[string][]pbItem{"partitions": nil, "rows": nil} {
				desc := &cefaspb.TableDescriptor{Name: table, KeySchema: &cefaspb.KeySchema{Pk: "k"}}
				for i := range byte(60) {
					keys = append(keys, pbItem{"k": pbBinary(0xff, i)})
				}
				if table == "rows" {
					desc.KeySchema.Sk = "s"
					for i, key := range keys {
						key["k"], key["s"] = pbBinary(byte(i%3)), []*cefaspb.AttributeValue{pbBinary(byte(i)), pbString(string(rune(i))), attrPB(num(fmt.Sprint(i)))}[i%4%3]
					}
				}
				c.anywhere(t, "create "+table, func(n *multiRaftServerNode) error {
					_, err := n.server.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: desc})
					return err
				})
				var want []string
				for _, key := range keys {
					want = append(want, fmt.Sprint(rawKey(fromPBKey(key))))
					key["v"] = pbString("the same")
					c.anywhere(t, "put", func(n *multiRaftServerNode) error {
						_, err := n.server.PutItem(ctx, &cefaspb.PutItemRequest{Table: table, Item: key})
						return err
					})
				}
				slices.Sort(want)
				scans := map[string]func(n *multiRaftServerNode, limit int) ([]types.Item, error){
					"Scan": func(n *multiRaftServerNode, limit int) (out []types.Item, err error) {
						got := &itemStream{}
						err = n.server.Scan(&cefaspb.ScanRequest{Table: table, Limit: int32(limit)}, got)
						for _, item := range got.items {
							out = append(out, fromPBKey(item.GetAttributes()))
						}
						return out, err
					},
					"SQL": func(n *multiRaftServerNode, limit int) (out []types.Item, err error) {
						got, err := n.server.Sql(ctx, &cefaspb.SqlRequest{Query: fmt.Sprintf("SELECT * FROM %s ALLOW SCAN LIMIT %d", table, limit)})
						for _, item := range got.GetRows() {
							out = append(out, fromPBKey(item.GetAttributes()))
						}
						return out, err
					},
					"HTTP SQL": func(n *multiRaftServerNode, limit int) ([]types.Item, error) {
						var got struct{ Rows []ddbjson.Item }
						err := post(n.http, "/v1/Sql", sqlBody(fmt.Sprintf("SELECT * FROM %s ALLOW SCAN LIMIT %d", table, limit)), &got)
						return fromDDB(got.Rows...), err
					},
				}
				for api, scan := range scans {
					for _, node := range c.nodes {
						for _, limit := range []int{len(want), 1000, 7} {
							var got []string
							var err error
							for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
								var rows []types.Item
								rows, err = scan(node, limit)
								got = nil
								for _, row := range rows {
									got = append(got, fmt.Sprint(rawKey(row)))
								}
								if slices.Sort(got); err == nil && (slices.Equal(got, want) || limit < len(want) && len(got) == limit) {
									break
								}
							}
							if limit < len(want) {
								if len(slices.Compact(got)) != limit || slices.ContainsFunc(got, func(key string) bool { return !slices.Contains(want, key) }) {
									t.Errorf("%s of %s on %s with limit %d: %v, %v", api, table, node.id, limit, got, err)
								}
							} else if !slices.Equal(got, want) {
								t.Errorf("%s of %s on %s: %d rows, %v, want %d", api, table, node.id, len(got), err, len(want))
							}
						}
					}
				}
			}
		})
	}
}

func pbBinary(b ...byte) *cefaspb.AttributeValue {
	return &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_B{B: b}}
}

// fromPBKey is fromPB for an item that has binary keys.
func fromPBKey(item pbItem) types.Item {
	out := fromPB(item)
	for name, v := range item {
		if b, ok := v.GetValue().(*cefaspb.AttributeValue_B); ok {
			out[name] = types.AttributeValue{T: types.AttrB, B: b.B}
		}
	}
	return out
}

func rawKey(item types.Item) string {
	return fmt.Sprintf("%v %x %q %v|%v %x %q %v", item["k"].T, item["k"].B, item["k"].S, item["k"].N, item["s"].T, item["s"].B, item["s"].S, item["s"].N)
}
