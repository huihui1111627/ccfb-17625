package engine

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"tunnel-sync/internal/simnet"
)

// newTestHub builds a hub over root with a temp work dir.
func newTestHub(t *testing.T, root string) *Hub {
	t.Helper()
	work := t.TempDir()
	h, err := NewHub(Config{Root: root, WorkDir: work, UseAuto: true, Batch: 1 << 20}, map[string]*simnet.Link{})
	if err != nil {
		t.Fatalf("NewHub: %v", err)
	}
	return h
}

// newTestClient builds a client over root with a temp work dir.
func newTestClient(t *testing.T, root string) *Client {
	t.Helper()
	c, err := NewClient(ClientConfig{Root: root, WorkDir: t.TempDir(), UseAuto: true})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return c
}

// writeTree writes name -> content under root.
func writeTree(t *testing.T, root string, files map[string][]byte) {
	t.Helper()
	for name, data := range files {
		p := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// fastLink returns a link with effectively unlimited bandwidth and no latency
// so round-trip tests finish quickly.
func fastLink(name string) *simnet.Link {
	b := simnet.Budget{UpBps: 1 << 40, DownBps: 1 << 40, RTT: time.Millisecond, Chunk: 1 << 20}
	return simnet.NewLink(name, b, 1)
}

// linkRobot binds a client to the hub with a fast link.
func linkRobot(t *testing.T, h *Hub, c *Client, robot string) *simnet.Link {
	t.Helper()
	l := fastLink(robot)
	h.SetLink(robot, l)
	h.RegisterPeer(robot, c.Peer())
	return l
}

func futureTime() time.Time { return time.Now().Add(3 * time.Second) }
