package wildmatch

import "testing"

func TestPatterns(t *testing.T) {
	cases := []struct {
		pat, path string
		want      bool
	}{
		{"*", "a", true},
		{"*", "a/b", true}, // bare patterns also test the final element
		{"**", "a/b", true},
		{"**/*", "a/b", true},
		{"**/*", "a", true},
		{"maps/**/*.pcd", "maps/2026/01/floor.pcd", true},
		{"maps/**/*.pcd", "maps/floor.pcd", true},
		{"maps/**/*.pcd", "models/floor.pcd", false},
		{"*.tmp", "x/y/z.tmp", true},
		{"*.tmp", "x/y/z.tmp.bak", false},
		{"tmp/**/*", "tmp/a/b", true},
		{"tmp/**", "tmp/a/b", true},
		{"tmp/**", "tmp", false},
		{"?oom", "room", true},
		{"?oom", "r/oom", false},
		{"[a-c]at", "bat", true},
		{"[!a-c]at", "bat", false},
		{"m[0-9][0-9].bin", "m07.bin", true},
		{"\\*literal", "*literal", true},
		{"\\*literal", "xliteral", false},
		{"**/models/*.onnx", "robot/models/a.onnx", true},
	}
	for _, c := range cases {
		p, err := Compile(c.pat)
		if err != nil {
			t.Fatalf("compile %q: %v", c.pat, err)
		}
		if got := p.Match(c.path); got != c.want {
			t.Errorf("Match(%q, %q) = %v, want %v", c.pat, c.path, got, c.want)
		}
	}
}

func TestSet(t *testing.T) {
	s, err := SetFrom([]string{"*.tmp", "scratch/**"})
	if err != nil {
		t.Fatal(err)
	}
	if !s.MatchesAny("scratch/deep/f") || !s.MatchesAny("dir/a.tmp") {
		t.Fatal("set missed a match")
	}
	if s.MatchesAny("maps/a.pcd") {
		t.Fatal("set false positive")
	}
}

func TestErrors(t *testing.T) {
	for _, bad := range []string{"", "[", "a\\", "[a-", "[/]"} {
		if _, err := Compile(bad); err == nil {
			t.Errorf("Compile(%q) unexpectedly succeeded", bad)
		}
	}
}
