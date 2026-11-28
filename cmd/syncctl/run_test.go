package main

import (
	"testing"

	"tunnel-sync/internal/cmdline"
)

func TestExitCodes(t *testing.T) {
	if code := exitCode(&exitErr{2, errText("bad")}); code != 2 {
		t.Fatalf("exit code %d", code)
	}
	if code := exitCode(errText("plain")); code != 1 {
		t.Fatalf("plain error code %d", code)
	}
}

func TestChunkPolicy(t *testing.T) {
	f := &cmdline.Flags{Spec: "auto"}
	p := chunkPolicy(f)
	if !p.Auto {
		t.Fatal("auto not selected")
	}
	f.Spec = "cdc:8192"
	p = chunkPolicy(f)
	if p.Auto || p.Spec != "cdc:8192" {
		t.Fatalf("policy %+v", p)
	}
}
