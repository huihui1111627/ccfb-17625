package report

import (
	"bytes"
	"encoding/csv"
	"strings"
	"testing"
	"time"
)

func TestCSVRoundTrip(t *testing.T) {
	r := &Report{GeneratedAt: time.Unix(1700000000, 0), RunID: "r1"}
	r.Rows = []FileRow{
		{Robot: "robot-01", Path: "maps/a.pcd", Action: "updated", BeforeSize: 100, AfterSize: 120, BeforeHash: "aa", AfterHash: "bb", BytesSent: 20, Status: "ok", Verified: true},
		{Robot: "robot-02", Path: "deep, slot/name \"x\".bin", Action: "up-to-date", BeforeSize: 50, AfterSize: 50, Status: "ok", Verified: true},
	}
	Summarize(r)
	var buf bytes.Buffer
	if err := WriteCSV(&buf, r); err != nil {
		t.Fatal(err)
	}
	cr := csv.NewReader(strings.NewReader(buf.String()))
	recs, err := cr.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 4 {
		t.Fatalf("got %d records", len(recs))
	}
	if recs[3][0] != "TOTAL" || recs[3][7] != "20" {
		t.Fatalf("total row: %+v", recs[3])
	}
	if recs[2][1] != `deep, slot/name "x".bin` {
		t.Fatalf("quoting lost: %q", recs[2][1])
	}
	if r.TransferBytes != 20 || r.FullBytes != 120 || r.Changed != 1 {
		t.Fatalf("totals wrong: %+v", r)
	}
	if r.SavingsPct() < 83 || r.SavingsPct() > 84 {
		t.Fatalf("savings %.1f", r.SavingsPct())
	}
}

func TestText(t *testing.T) {
	r := &Report{RunID: "r", GeneratedAt: time.Unix(1, 0), Rows: []FileRow{{Robot: "r", Path: "very/long/path/that/exceeds/the/column/width/file.pcd", Action: "updated"}}}
	var b bytes.Buffer
	if err := WriteText(&b, r); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(b.String(), "sync report") {
		t.Fatal("no header")
	}
}
