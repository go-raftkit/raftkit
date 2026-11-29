package node_test

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-raftkit/raftkit/node"
	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/go-metrics"
	"github.com/hashicorp/raft"
)

// captureStderr runs f with os.Stderr redirected to a pipe and returns what
// was written. Tests using it must not run in parallel.
func captureStderr(t *testing.T, f func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stderr
	os.Stderr = w
	out := make(chan string, 1)
	go func() {
		var b bytes.Buffer
		io.Copy(&b, r)
		out <- b.String()
	}()
	func() {
		defer func() { os.Stderr = old; w.Close() }()
		f()
	}()
	return <-out
}

// bootApplyShutdown boots a single-node cluster, applies one command, takes a
// snapshot and shuts down, exercising raft, the snapshot store and (when
// bind is set) the TCP transport.
func bootApplyShutdown(t *testing.T, cfg node.Config) {
	t.Helper()
	notify := make(chan bool, 4)
	rc := raft.DefaultConfig()
	if cfg.Raft != nil {
		c := *cfg.Raft
		rc = &c
	}
	rc.NotifyCh = notify
	cfg.Raft = rc
	cfg.ID, cfg.FSM, cfg.Bootstrap = "n1", newSnapFSM(), true
	n, err := node.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-notify:
	case <-time.After(15 * time.Second):
		t.Fatal("no leadership within 15s")
	}
	if _, err := n.Apply([]byte("x"), 10*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := n.Raft.Snapshot().Error(); err != nil {
		t.Fatal(err)
	}
	if err := n.Shutdown(); err != nil {
		t.Fatal(err)
	}
}

// TestQuietByDefault: with no logger configured, a durable TCP node writes
// nothing to stderr. The control proves the capture sees raft's default noise.
func TestQuietByDefault(t *testing.T) {
	control := captureStderr(t, func() {
		_, trans := raft.NewInmemTransport("c")
		defer trans.Close()
		m := raft.NewInmemStore()
		rc := raft.DefaultConfig()
		rc.LocalID = "c"
		r, err := raft.NewRaft(rc, newSnapFSM(), m, m, raft.NewInmemSnapshotStore(), trans)
		if err != nil {
			t.Error(err)
			return
		}
		r.Shutdown().Error()
	})
	if !strings.Contains(control, "raft") {
		t.Fatalf("control: stderr capture saw no raft output: %q", control)
	}

	got := captureStderr(t, func() {
		bootApplyShutdown(t, node.Config{
			DataDir:  filepath.Join(t.TempDir(), "raft"),
			BindAddr: "127.0.0.1:0",
		})
	})
	if got != "" {
		t.Fatalf("default node wrote to stderr:\n%s", got)
	}
}

// TestProvidedLoggerReceivesEntries: a caller's hclog logger gets raft,
// snapshot-store and transport entries, and stderr stays silent.
func TestProvidedLoggerReceivesEntries(t *testing.T) {
	var buf syncBuffer
	logger := hclog.New(&hclog.LoggerOptions{Name: "kit", Output: &buf, Level: hclog.Debug})
	rc := raft.DefaultConfig()
	rc.Logger = logger
	stderr := captureStderr(t, func() {
		bootApplyShutdown(t, node.Config{
			DataDir:  filepath.Join(t.TempDir(), "raft"),
			BindAddr: "127.0.0.1:0",
			Raft:     rc,
		})
		// The transport only logs on peer traffic: join a follower so the
		// leader dials it and its listener logs "accepted connection".
		joinFollower(t, rc)
	})
	if stderr != "" {
		t.Fatalf("provided logger, yet stderr got:\n%s", stderr)
	}
	log := buf.String()
	for _, want := range []string{"kit: entering leader state", "kit.snapshot: creating new snapshot", "kit.net: accepted connection"} {
		if !strings.Contains(log, want) {
			t.Errorf("logger output lacks %q:\n%s", want, log)
		}
	}
}

// TestRaftEmitsMetrics mutates PROCESS-GLOBAL state (metrics.NewGlobal), so it
// must not run under t.Parallel. It installs a global in-memory sink (the caller's job)
// and asserts raft's own metrics arrive; raftkit wraps nothing.
func TestRaftEmitsMetrics(t *testing.T) {
	sink := metrics.NewInmemSink(10*time.Millisecond, time.Minute)
	conf := metrics.DefaultConfig("kit")
	conf.EnableHostname, conf.EnableRuntimeMetrics = false, false
	if _, err := metrics.NewGlobal(conf, sink); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { metrics.NewGlobal(conf, &metrics.BlackholeSink{}) })

	bootApplyShutdown(t, node.Config{InMemory: true})

	seen := map[string]bool{}
	for _, iv := range sink.Data() {
		iv.RLock()
		for k := range iv.Counters {
			seen[k] = true
		}
		for k := range iv.Samples {
			seen[k] = true
		}
		iv.RUnlock()
	}
	for _, want := range []string{"kit.raft.state.leader", "kit.raft.commitTime"} {
		if !seen[want] {
			t.Errorf("metric %q not emitted; saw %v", want, fmt.Sprint(keys(seen)))
		}
	}
}

func keys(m map[string]bool) []string {
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	return ks
}

// joinFollower boots a leader and a joined follower, both with rc's logger.
func joinFollower(t *testing.T, rc *raft.Config) {
	t.Helper()
	notify := make(chan bool, 4)
	lrc := *rc
	lrc.NotifyCh = notify
	mk := func(id string, c *raft.Config, boot bool) *node.Node {
		n, err := node.New(node.Config{ID: id, FSM: newSnapFSM(), InMemory: true,
			BindAddr: "127.0.0.1:0", Bootstrap: boot, Raft: c})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	leader := mk("l", &lrc, true)
	defer leader.Shutdown()
	follower := mk("f", rc, false)
	defer follower.Shutdown()
	select {
	case <-notify:
	case <-time.After(15 * time.Second):
		t.Fatal("no leadership within 15s")
	}
	addVoter(t, leader, follower, "f")
	// A commit needs the follower's ack, so a connection has been accepted.
	if _, err := leader.Apply([]byte("x"), 30*time.Second); err != nil {
		t.Fatal(err)
	}
}
