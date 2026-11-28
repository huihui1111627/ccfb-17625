// Package cmdline parses the small flag vocabulary the syncctl binary uses.
//
// It is a thin, testable wrapper over the standard flag package: every flag is
// registered and documented in one place, so cmd/syncctl stays short.
package cmdline

import (
	"flag"
	"fmt"
	"os"
	"time"
)

// Flags is the parsed command line.
type Flags struct {
	Mode      string // "serve", "selftest", "diff", "sync", "demo-create"
	Root      string
	Seed      int64
	Addr      string
	Config    string
	Spec      string
	Robots    string
	Rounds    int
	Faults    bool
	Layout    Layout
	Quiet     bool
	OutJSON   string
	Bandwidth int64
	Duration  time.Duration
}

// Layout is the demo corpus size knobs.
type Layout struct {
	Maps       int
	MapMB      int
	ModelMB    int
	SmallN     int
	Robots     int
	RobotMapMB int
}

// Parse reads os.Args into Flags.
func Parse(args []string) (*Flags, error) {
	f := &Flags{}
	fs := flag.NewFlagSet("syncctl", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	fs.StringVar(&f.Mode, "mode", "serve", "serve | selftest | diff | sync | demo-create")
	fs.StringVar(&f.Root, "root", "", "corpus root (created if missing)")
	fs.Int64Var(&f.Seed, "seed", 42, "deterministic seed for the demo corpus and faults")
	fs.StringVar(&f.Addr, "addr", "", "HTTP listen address (serve mode)")
	fs.StringVar(&f.Config, "config", "", "configuration file path")
	fs.StringVar(&f.Spec, "chunk", "auto", "chunk policy: auto or cdc:8192 / fixed:4096")
	fs.StringVar(&f.Robots, "robots", "robot-01,robot-02,robot-03", "comma-separated robot names")
	fs.IntVar(&f.Rounds, "rounds", 4, "number of edit-and-sync rounds (selftest)")
	fs.BoolVar(&f.Faults, "faults", true, "inject outages and source edits during selftest syncs")
	fs.BoolVar(&f.Quiet, "quiet", false, "less logging")
	fs.Int64Var(&f.Bandwidth, "bandwidth", 0, "selftest radio limit in bytes/s per direction (0 = 8 MiB/s; the dashboard uses -config)")
	fs.StringVar(&f.OutJSON, "out", "", "write the result JSON here")
	fs.IntVar(&f.Layout.Maps, "maps", 4, "number of large maps in the demo corpus")
	fs.IntVar(&f.Layout.MapMB, "map-mb", 48, "size of each map in MiB")
	fs.IntVar(&f.Layout.ModelMB, "model-mb", 32, "size of each model in MiB")
	fs.IntVar(&f.Layout.SmallN, "small-files", 40, "number of small config files")
	fs.IntVar(&f.Layout.Robots, "robot-count", 3, "number of robots in the demo corpus")
	fs.IntVar(&f.Layout.RobotMapMB, "robot-map-mb", 8, "map bytes already on each robot at deploy time")
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "syncctl: sync a hub directory to tunnel robots (serve | diff | selftest | demo-create)\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if f.Root == "" {
		return nil, fmt.Errorf("-root is required")
	}
	switch f.Mode {
	case "serve", "selftest", "diff", "sync", "demo-create":
	default:
		return nil, fmt.Errorf("unknown -mode %q", f.Mode)
	}
	return f, nil
}

// RobotNames splits the robots list.
func (f *Flags) RobotNames() []string {
	if f.Robots == "" {
		return nil
	}
	out := []string{}
	cur := ""
	for _, r := range f.Robots + "," {
		if r == ',' {
			if cur != "" {
				out = append(out, cur)
			}
			cur = ""
			continue
		}
		if r == ' ' || r == '\t' {
			continue
		}
		cur += string(r)
	}
	return out
}
