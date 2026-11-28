package web

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// TestDashboardScriptSmoke loads app.js in a stubbed browser context and
// exercises its pure formatting/matching helpers. It catches the most common
// way a no-build-step dashboard rots: a syntax error or a renamed helper.
func TestDashboardScriptSmoke(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	assetsDir, err := filepath.Abs("assets")
	if err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(t.TempDir(), "smoke.js")
	harness := `
const fs = require("fs");
const vm = require("vm");
const noop = () => {};
function el() {
  return { classList: { add: noop, remove: noop, toggle: noop, contains: () => false },
    addEventListener: noop, appendChild: noop, querySelector: () => el(),
    querySelectorAll: () => [], style: {}, dataset: {}, options: [], value: "",
    textContent: "", innerHTML: "", checked: false, title: "", disabled: false };
}
const grid = el();
global.document = { querySelector: (sel) => (sel === "#robotGrid" ? grid : el()),
  querySelectorAll: () => [], createElement: () => el(), addEventListener: noop, body: el() };
global.window = { pageXOffset: 0 };
global.fetch = async () => ({ ok: true, json: async () => ({}) });
global.setInterval = () => 0;
global.setTimeout = noop;
global.alert = noop;
const src = fs.readFileSync(process.argv[2], "utf8");
const ctx = vm.createContext(global);
vm.runInContext(src, ctx);
const cases = [
  [ctx.fmtBytes(1536), "1.50 KiB"],
  [ctx.pct(0.9936), "99.4%"],
  [ctx.esc('<a b="c">'), "&lt;a b=&quot;c&quot;&gt;"],
  [ctx.wildmatch("maps/*", "maps/a.pcd"), true],
  [ctx.wildmatch("maps/*", "maps/sub/a.pcd"), false],
  [ctx.wildmatch("*.tmp", "a/b/c.tmp"), true],
];
for (const [got, want] of cases) if (got !== want) throw new Error("got " + JSON.stringify(got) + " want " + JSON.stringify(want));
// renderStatus must not throw and must emit bar segments for a reuse file.
const fixture = { running: true, paused: false, totals: { transfer_bytes: 1000, full_bytes: 1 << 20 },
  robots: [{ robot: "r1", online: true, down_bps: 2048, up_bps: 0, bytes_sent: 4096, reused_ratio: 0.5,
    walk_total: 1, walk_done: 1,
    files: [{ path: "maps/a.pcd", status: "busy", new_bytes: 100, reused_bytes: 900,
      segments: [{ kind: "reuse", start: 0, len: 900, level: 1 }, { kind: "new", start: 900, len: 100, level: 0 }] }]}] };
ctx.renderStatus(fixture);
if (!grid.innerHTML.includes("bar")) throw new Error("no bar markup: " + grid.innerHTML);
console.log("ok");
`
	if err := os.WriteFile(script, []byte(harness), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(node, script, filepath.Join(assetsDir, "app.js"))
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("dashboard smoke failed: %v\n%s", err, out)
	}
	if string(out) != "ok\n" {
		t.Fatalf("unexpected output %q", out)
	}
}
