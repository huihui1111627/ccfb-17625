package engine

import (
	"context"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

// TestTwoDayCycle simulates day 1 (new files) and day 2 (an edited map plus a
// renamed file), asserting day 2 is cheap and correct.
func TestTwoDayCycle(t *testing.T) {
	rng := rand.New(rand.NewPCG(21, 22))
	base := randBytes(rng, 2_000_000)
	edited := append(append([]byte{}, base[:1_000_000]...), base[1_000_100:]...)
	edited = append(edited, randBytes(rng, 200)...)

	hubRoot := t.TempDir()
	robotRoot := t.TempDir()
	writeTree(t, hubRoot, map[string][]byte{"maps/day1.pcd": base, "notes.txt": []byte("hello")})

	hub := newTestHub(t, hubRoot)
	client := newTestClient(t, robotRoot)
	linkRobot(t, hub, client, "r1")

	if _, err := hub.Sync(context.Background(), "r1"); err != nil {
		t.Fatal(err)
	}

	// Day 2: edit the map in place and rename notes.
	writeTree(t, hubRoot, map[string][]byte{"maps/day1.pcd": edited, "renamed.txt": []byte("hello")})
	os.Remove(filepath.Join(hubRoot, "notes.txt"))
	hub2 := newTestHub(t, hubRoot) // fresh hub state, same work dir semantics
	// Reuse the same links/peers.
	hub2.SetLink("r1", hub.Link("r1"))
	hub2.RegisterPeer("r1", client.Peer())

	rep, err := hub2.Sync(context.Background(), "r1")
	if err != nil {
		t.Fatal(err)
	}
	var mapRep FileReport
	for _, f := range rep.Files {
		if f.Path == "maps/day1.pcd" {
			mapRep = f
		}
	}
	if mapRep.Status != StatusOK {
		t.Fatalf("day2 map failed: %+v", mapRep)
	}
	if mapRep.NewBytes > int64(len(edited))/5 {
		t.Fatalf("day2 sent too much for a small edit: %d of %d", mapRep.NewBytes, len(edited))
	}
	got, err := os.ReadFile(filepath.Join(robotRoot, "maps", "day1.pcd"))
	if err != nil || string(got) != string(edited) {
		t.Fatalf("day2 map bytes wrong: %v", err)
	}
	// Rename should be cheap: bytes came from the old notes.txt.
	var ren FileReport
	for _, f := range rep.Files {
		if f.Path == "renamed.txt" {
			ren = f
		}
	}
	if ren.Status != StatusOK || ren.DataBytes != 0 {
		t.Fatalf("rename not served from local copy: %+v", ren)
	}
}
