package cluster

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/catalog"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/internal/testutil/random"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// These tests run a cluster in a process of its own, and kill it: a process takes with it
// what it has not given to the operating system yet. By default, no node waits for the disk
// before it confirms a write, so each store and each log can lose its last ones.

const killedEnv = "CEFAS_TEST_KILLED" // the nodes, for the process that will be killed

// killed runs live with some nodes in another process, which dies when live calls die. Then
// it starts the same nodes here. Without Raft there is one node.
func killed(t *testing.T, nodes, shards int, live func(c *raftNodes, die func())) *raftNodes {
	t.Helper()
	const dying = "ready to be killed"
	if raw := os.Getenv(killedEnv); raw != "" {
		var cfgs []Config
		if err := json.Unmarshal([]byte(raw), &cfgs); err != nil {
			t.Fatal(err)
		}
		live(startRaftNodes(t, cfgs), func() {
			fmt.Println(dying)
			select {}
		})
		t.Fatal("the process is still alive")
	}
	cfgs := raftConfigs(t, max(nodes, 1), shards, 0)
	if nodes == 0 {
		cfgs[0].MuxAddr, cfgs[0].Peers = "", nil
	}
	for i := range cfgs {
		cfgs[i].LogOutput = nil
		cfgs[i].HeartbeatMS, cfgs[i].ElectionMS, cfgs[i].LeaderLeaseMS = 300, 500, 300 // the lead should stay where it is
	}
	raw, err := json.Marshal(cfgs)
	if err != nil {
		t.Fatal(err)
	}
	name := strings.Split(t.Name(), "/")
	for i := range name {
		name[i] = "^" + regexp.QuoteMeta(name[i]) + "$"
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run", strings.Join(name, "/"), "-test.v")
	cmd.Env = append(os.Environ(), killedEnv+"="+string(raw))
	out, err := cmd.StdoutPipe()
	if err == nil {
		err = cmd.Start()
	}
	if err != nil {
		t.Fatal(err)
	}
	var said []string
	lines := bufio.NewScanner(out)
	for lines.Scan() && lines.Text() != dying {
		said = append(said, lines.Text())
	}
	died := lines.Text() == dying
	if err := cmd.Process.Kill(); err != nil && died {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	if !died {
		t.Fatalf("the process did not get there:\n%s", strings.Join(said, "\n"))
	}

	for i := range cfgs {
		log := &lastLines{}
		cfgs[i].LogOutput = log
		t.Cleanup(func() {
			if t.Failed() {
				t.Logf("the log of %s:\n%s", cfgs[i].SelfID, log)
			}
		})
	}
	c := startRaftNodes(t, cfgs)
	if nodes > 0 {
		eventually(t, "every shard has a leader", func() error {
			for _, sh := range c.nodes[0].Shards() {
				if c.leader(sh.ID) < 0 {
					return fmt.Errorf("shard %d has none", sh.ID)
				}
			}
			return nil
		})
	}
	return c
}

// lastLines keeps the end of a log.
type lastLines struct {
	mu    sync.Mutex
	lines [][]byte
}

func (l *lastLines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines[max(0, len(l.lines)-150):], bytes.Clone(p))
	return len(p), nil
}

func (l *lastLines) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return string(bytes.Join(l.lines, nil))
}

// toDisk makes all that the nodes have survive the end of the process.
func (c *raftNodes) toDisk(t *testing.T) {
	t.Helper()
	for _, m := range c.nodes {
		for _, sh := range m.Shards() {
			err := sh.Storage.Raw().Flush()
			if sh.RaftStorage != nil {
				err = errors.Join(err, sh.RaftStorage.Raw().Flush())
			}
			if err != nil {
				t.Fatal(err)
			}
		}
	}
}

// onLeader0 is onLeader, also for a node without Raft.
func (c *raftNodes) onLeader0(t *testing.T, what string, do func(m *Manager) error) {
	t.Helper()
	if sh, _ := c.nodes[0].Shard(0); sh.Raft == nil {
		eventually(t, what, func() error { return do(c.nodes[0]) })
		return
	}
	c.onLeader(t, what, do)
}

// TestKilledDuringAHandover kills all nodes at each step of a handover. The rows that were on
// the disk before are still there, each of them on the shard that the placement says, and
// the handover comes to its end.
func TestKilledDuringAHandover(t *testing.T) {
	const count = 400
	id := func(i int) string { return fmt.Sprintf("row-%d", i) }
	for i, nodes := range []int{0, 1, 3} {
		for j, mv := range movers() {
			for k, step := range handoverSteps {
				if !random.Case(i+j+k, 6) {
					continue
				}
				t.Run(fmt.Sprintf("%d with Raft/%s/%s", nodes, mv.name, step), func(t *testing.T) {
					t.Parallel()
					const from, to = 1, 2
					c := killed(t, nodes, 2, func(c *raftNodes, die func()) {
						rows := newTestRows(t, "events", c.nodes...)
						ids := make([]string, 100)
						for i := range count / len(ids) {
							for j := range ids {
								ids[j] = id(i*len(ids) + j)
							}
							eventually(t, "write", func() (err error) {
								for _, id := range ids {
									err = errors.Join(err, rows.write(id, 1))
								}
								return err
							})
						}
						c.onLeader0(t, "start", func(m *Manager) error {
							_, _, err := mv.tryStart(m, from)
							return err
						})
						c.toDisk(t)
						change := func(from, to int) {
							for i := from; i < to; i++ {
								if err := rows.write(id(i), 2); err != nil {
									t.Error(err)
								}
							}
						}
						change(0, count/4)
						for _, m := range c.nodes {
							m.testStep = func(at string) error {
								if at == phaseCopied {
									change(count/4, count/2) // so that there is something to copy later
								}
								if at == step {
									die()
								}
								return nil
							}
						}
						c.onLeader0(t, "finalize", func(m *Manager) error {
							_, err := mv.finalize(m, from, to, 0)
							return err
						})
					})

					rows := testRowsOf("events", c.nodes...)
					var lost, failed []string
					var last error
					for i := range count {
						if len(failed) > 0 { // so do not wait as long for each of the others
							for _, m := range c.nodes {
								m.routeWait = time.Millisecond
							}
							rows.patience = 10 * time.Millisecond
						}
						switch version, err := rows.read(id(i)); {
						case err != nil:
							failed, last = append(failed, id(i)), err
						case version == 0:
							lost = append(lost, id(i))
						default:
							rows.versions[id(i)] = version
						}
					}
					// A row that could not be read at that moment is read once more, with the usual patience: right after
					// its start, Raft can be too busy on a slow computer to take a request in time.
					for _, m := range c.nodes {
						m.routeWait = defaultRouteWait
					}
					rows.patience = 0
					again := failed
					failed = nil
					for _, id := range again {
						switch version, err := rows.read(id); {
						case err != nil:
							failed, last = append(failed, id), err
						case version == 0:
							lost = append(lost, id)
						default:
							rows.versions[id] = version
						}
					}
					if len(lost)+len(failed) > 0 {
						t.Fatalf("after the kill: of %d rows, %d are lost, and %d cannot be read (%v)", count, len(lost), len(failed), last)
					}
					rows.check(t, "after the kill")
					var result moverResult
					c.onLeader0(t, "finalize", func(m *Manager) (err error) {
						result, err = mv.finalize(m, from, to, 0)
						return err
					})
					if result.phase != phaseDone || !result.verification.Verified {
						t.Errorf("result %+v", result)
					}
					c.waitEpoch(t, c.nodes[max(c.leader(0), 0)].RoutingEpoch())
					rows.check(t, "after the handover")
					rows.checkStores(t, "after the handover")
					rows.change(t, 3)
					rows.check(t, "after more writes")
					rows.checkStores(t, "after more writes")
				})
			}
		}
	}
}

// TestKilledAfterAChangeOfTheCatalog kills all nodes while they create and build a view, or
// after they drop its table. The catalog is on one shard, and the rows are on the others. So
// after the crash none of them may lack what another one relies on.
func TestKilledAfterAChangeOfTheCatalog(t *testing.T) {
	const count = 300
	id := func(i int) string { return fmt.Sprintf("row-%d", i) }
	for i, nodes := range []int{0, 1, 3} {
		// follow opens the catalogs, and makes the first node the leader of all shards.
		follow := func(t *testing.T, c *raftNodes) *catalog.Catalog {
			t.Helper()
			var first *catalog.Catalog
			for _, m := range c.nodes {
				shard0, _ := m.Shard(0)
				cat, err := catalog.Open(shard0.Storage)
				if err == nil && nodes > 0 { // without Raft, it would not see the table that another one creates
					err = cat.Whole(t.Context(), 20*time.Second)
				}
				if err != nil {
					t.Fatal(err)
				}
				m.OnOpen(func(sh *Shard) { sh.Storage.SetDerivedTables(cat) })
				if first == nil {
					first = cat
				}
			}
			if nodes > 0 {
				c.lead(t, 0, 0, 1)
			}
			return first
		}
		// asLeader repeats what only the leader of all shards can do: it can lose the lead.
		asLeader := func(t *testing.T, c *raftNodes, what string, do func() error) {
			t.Helper()
			eventually(t, what, func() error {
				if nodes > 0 {
					c.lead(t, 0, 0, 1)
				}
				return do()
			})
		}
		create := func(t *testing.T, c *raftNodes, cat *catalog.Catalog) {
			t.Helper()
			asLeader(t, c, "create the view", func() error {
				if _, ok := cat.DerivedTable("kinds"); ok {
					return nil
				}
				_, err := cat.CreateView(types.MaterializedViewDescriptor{
					Name: "kinds", BaseTable: "events", KeySchema: types.KeySchema{PK: "kind", SK: "id"}, RefreshPolicy: types.RefreshPolicy{Mode: types.RefreshModeEager},
				})
				return err
			})
		}
		build := func(t *testing.T, c *raftNodes, cat *catalog.Catalog, at func(string)) {
			t.Helper()
			asLeader(t, c, "build the view", func() error {
				table, err := cat.StartRebuild("kinds")
				if err != nil {
					return err
				}
				at("begun")
				if err := c.nodes[0].EachPart(context.Background(), true, func(ctx context.Context, sh *Shard, part pebble.Part) error {
					_, err := sh.Storage.Part(part).BuildDerived(ctx, table)
					return err
				}); err != nil {
					return err
				}
				at("built")
				return cat.EndRebuild(table, 0, nil)
			})
		}
		for j, step := range []string{"created", "begun", "built", "done", "written", "dropped"} {
			if !random.Case(i+j, 2) {
				continue
			}
			t.Run(fmt.Sprintf("%d with Raft/%s", nodes, step), func(t *testing.T) {
				t.Parallel()
				c := killed(t, nodes, 2, func(c *raftNodes, die func()) {
					at := func(now string) {
						if now == step {
							die()
						}
					}
					cat := follow(t, c)
					rows := newTestRows(t, "events", c.nodes...)
					write := func(version int) {
						for i := range count {
							if err := rows.write(id(i), version); err != nil {
								t.Fatal(err)
							}
						}
					}
					write(1)
					c.toDisk(t)
					create(t, c, cat)
					at("created")
					build(t, c, cat, at)
					at("done")
					write(2)
					at("written")
					if err := rows.recreate(c.nodes[0]); err != nil {
						t.Fatal(err)
					}
					at("dropped")
				})

				cat := follow(t, c)
				rows := testRowsOf("events", c.nodes...)
				for i := range count {
					version, err := rows.read(id(i))
					if err != nil || (version == 0) != (step == "dropped") {
						t.Fatalf("after the kill, row %s has version %d (%v)", id(i), version, err)
					}
					rows.versions[id(i)] = version
				}
				rows.check(t, "after the kill")
				view, ok := cat.DerivedTable("kinds")
				switch {
				case ok == (step == "dropped"):
					t.Fatalf("there is a view: %v", ok)
				case !ok:
					create(t, c, cat)
				case (view.Built == view.Generation) != (step == "done" || step == "written"):
					t.Errorf("the view is %+v", view.Derivation)
				}
				if step != "done" && step != "written" {
					build(t, c, cat, func(string) {})
				}
				rows.checkView(t, cat, "kinds", "after the kill")
				rows.change(t, 3)
				rows.check(t, "after more writes")
				rows.checkView(t, cat, "kinds", "after more writes")
			})
		}
	}
}

// TestReplicaStartsFromNothing: what docs/upgrading.md tells an operator to do if a node cannot go on.
// The replicas of one shard after the other are deleted, also of shard 0, which has the placement, and
// of one that came from a split.
func TestReplicaStartsFromNothing(t *testing.T) {
	t.Parallel()
	c := openRaftNodes(t, 3, 2, 0)
	c.waitHints(t)
	rows := newTestRows(t, "events", c.nodes...)
	rows.change(t, 1)
	mv := movers()[0]
	var child uint32
	c.onLeader(t, "start", func(m *Manager) (err error) {
		_, child, err = mv.tryStart(m, 1)
		return err
	})
	c.onLeader(t, "finalize", func(m *Manager) error {
		_, err := mv.finalize(m, 1, child, 0)
		return err
	})
	for version, shard := range []uint32{child, 1, 0} {
		c.stop(t, 2)
		rows.nodes = c.nodes[:2]
		rows.change(t, version+2)
		if err := os.RemoveAll(filepath.Join(c.cfgs[2].Root, "shards", fmt.Sprint(shard))); err != nil {
			t.Fatal(err)
		}
		c.start(t, 2)
		rows.nodes = c.nodes
		eventually(t, fmt.Sprintf("n2 has shard %d", shard), func() error {
			sh, ok := c.nodes[2].Shard(shard)
			if !ok || !sh.HasReplica() {
				return errors.New("no replica")
			}
			return nil
		})
		rows.checkStores(t, fmt.Sprintf("without shard %d", shard))
	}
	c.lead(t, 2, 0, 1, child)
	rows.change(t, 5)
	rows.check(t, "in the end")
}
