// Package demo builds a deterministic, few-hundred-megabyte simulated tunnel
// corpus: point-cloud maps for the length of a gallery, several model weights,
// and a bag of small config files.
//
// Everything is seeded: the same seed produces byte-identical bytes on any run,
// so a failure can be reproduced by rerunning with the same seed. The corpus is
// laid out the way a real deployment is:
//
//   - a hub directory (the center machine), which is authoritative;
//   - one directory per robot, holding an older snapshot of the hub plus a few
//     robot-local artefacts the hub does not have.
//
// Generation is split in two stages so the caller can put the heavy files in
// place once and then run many edit rounds cheaply. The "edit rounds" are the
// mutations the task asks for: insert, delete, rewrite, append, rename, a
// batch of small-file changes, and a new model that resembles an old one.
package demo

import (
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"tunnel-sync/internal/rng"
)

// File is one generated corpus file (the manifest persisted between stages).
type File struct {
	Path string `json:"path"`
	Size int64  `json:"size"`
	Sum  string `json:"sum"`
	Role string `json:"role"` // "map", "model", "config", "aux"
}

// Corpus is a generated hub + robots layout.
type Corpus struct {
	Seed    int64    `json:"seed"`
	HubRoot string   `json:"hub_root"`
	Root    string   `json:"root"` // parent of robot dirs
	Rows    []File   `json:"files"`
	Robots  []string `json:"robots"`
}

// RobotNames, when set, overrides the generated robot directory names.
var RobotNames []string

// Layout is the sizes used for generation.
type Layout struct {
	Maps       int // number of large maps
	MapMB      int // MiB each
	ModelMB    int // MiB per model
	SmallN     int // small config files
	Robots     int
	RobotMapMB int // how much of the maps each robot starts with (cache)
}

// DefaultLayout is about 300-400 MB on disk before edits.
func DefaultLayout() Layout {
	return Layout{Maps: 4, MapMB: 48, ModelMB: 32, SmallN: 40, Robots: 3, RobotMapMB: 8}
}

// WriteStream writes n deterministic bytes through w and returns their SHA-256.
func WriteStream(w io.Writer, r *rng.Rand, n int64) ([32]byte, error) {
	h := sha256.New()
	buf := make([]byte, 1<<20)
	left := n
	for left > 0 {
		k := int64(len(buf))
		if k > left {
			k = left
		}
		r.Bytes(buf[:k])
		if _, err := w.Write(buf[:k]); err != nil {
			return [32]byte{}, err
		}
		h.Write(buf[:k])
		left -= k
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum, nil
}

// Create writes the corpus to root. It is idempotent per file: existing files of
// the expected size are kept, so re-running after an interrupt is cheap.
//
// The robots are *not* given identical copies for the whole map set: a robot
// is deployed with an older copy of the maps it patrols, which is what makes
// the first sync interesting. Generation of robots copies byte ranges from the
// hub files, so disk usage does not explode.
func Create(root string, seed int64, lay Layout) (*Corpus, error) {
	c := &Corpus{Seed: seed, HubRoot: filepath.Join(root, "hub"), Root: root}
	if err := os.MkdirAll(c.HubRoot, 0o755); err != nil {
		return nil, err
	}
	r := rng.New(uint64(seed))
	// Stable random streams per file so adding a file does not shift others.
	writeFile := func(rel string, size int64, role string, fileSeed uint64) error {
		path := filepath.Join(c.HubRoot, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		var sum [32]byte
		if st, err := os.Stat(path); err == nil && st.Size() == size {
			f, err := os.Open(path)
			if err != nil {
				return err
			}
			h := sha256.New()
			_, err = io.Copy(h, f)
			f.Close()
			if err != nil {
				return err
			}
			copy(sum[:], h.Sum(nil))
		} else {
			f, err := os.Create(path)
			if err != nil {
				return err
			}
			rr := rng.New(fileSeed)
			if _, err := WriteStream(f, rr, size); err != nil {
				f.Close()
				return err
			}
			sum2, err := func() ([32]byte, error) {
				if err := f.Sync(); err != nil {
					return [32]byte{}, err
				}
				hr := sha256.New()
				f.Seek(0, 0)
				_, err := io.Copy(hr, f)
				var s [32]byte
				copy(s[:], hr.Sum(nil))
				return s, err
			}()
			f.Close()
			if err != nil {
				return err
			}
			sum = sum2
		}
		c.Rows = append(c.Rows, File{Path: rel, Size: size, Sum: fmt.Sprintf("%x", sum), Role: role})
		return nil
	}
	// Maps: a gallery's floor and wall scans. They are slowly varying by
	// nature, which is why the incremental transfer is worth it.
	for i := 0; i < lay.Maps; i++ {
		rel := fmt.Sprintf("maps/gallery_%02d.pcd", i)
		if err := writeFile(rel, int64(lay.MapMB)<<20, "map", uint64(seed)+uint64(i)+1); err != nil {
			return nil, err
		}
	}
	// Models: the recognition network, versioned.
	for _, name := range []string{"perception.onnx", "localization.onnx"} {
		rel := "models/" + name
		if err := writeFile(rel, int64(lay.ModelMB)<<20, "model", uint64(seed)+0x9e37+uint64(len(name))); err != nil {
			return nil, err
		}
	}
	// Small configuration and calibration files.
	for i := 0; i < lay.SmallN; i++ {
		rel := fmt.Sprintf("config/calib_%02d.yaml", i)
		sz := r.Int63n(64<<10) + 200
		if err := writeFile(rel, sz, "config", uint64(seed)+0x5151+uint64(i)); err != nil {
			return nil, err
		}
	}
	// A route index and per-robot logs directory the hub also cares about.
	_ = writeFile("routes/index.json", 3<<20, "aux", uint64(seed)+0x7777)

	// Robots: each holds an older snapshot of part of the maps, the same
	// models (so those sync once), a few differing configs, and local
	// artefacts the hub never sees. Names may be supplied by the caller (the
	// self-test passes its own); otherwise robot-01.. are created.
	names := append([]string(nil), RobotNames...)
	if len(names) == 0 {
		for i := 0; i < lay.Robots; i++ {
			names = append(names, fmt.Sprintf("robot-%02d", i))
		}
	}
	for _, name := range names {
		c.Robots = append(c.Robots, name)
		root := filepath.Join(root, "robots", name)
		if err := os.MkdirAll(root, 0o755); err != nil {
			return nil, err
		}
	}
	// The initial robot copies are produced lazily by SeedRobots so that the
	// heavy map files are shared on disk where possible.
	return c, nil
}

// SeedRobots fills each robot with an older snapshot. It copies truncated map
// files (the robot was deployed before the maps were extended), exact model
// files, slightly different configs and a couple of extra files.
func SeedRobots(c *Corpus, lay Layout) error {
	for ri, name := range c.Robots {
		root := filepath.Join(c.Root, "robots", name)
		// Older snapshots of the maps: the first N MB of each map, which is
		// exactly the incremental case (prefix reuse, tail missing). Every
		// robot patrols the whole gallery, so every robot gets every map —
		// that is also the expensive case the incremental transfer exists for.
		for m := 0; m < lay.Maps; m++ {
			rel := fmt.Sprintf("maps/gallery_%02d.pcd", m)
			src := filepath.Join(c.HubRoot, rel)
			dst := filepath.Join(root, rel)
			if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
				return err
			}
			if err := copyPrefix(src, dst, int64(lay.RobotMapMB)<<20); err != nil {
				return err
			}
		}
		// Models are identical on deployment.
		for _, rel := range []string{"models/perception.onnx", "models/localization.onnx"} {
			src := filepath.Join(c.HubRoot, rel)
			dst := filepath.Join(root, rel)
			if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
				return err
			}
			if err := copyPrefix(src, dst, 1<<40); err != nil {
				return err
			}
		}
		// A few configs match, a few differ.
		rr := rng.New(uint64(c.Seed) + 0x3333 + uint64(ri))
		for k := 0; k < 12 && k < lay.SmallN; k++ {
			rel := fmt.Sprintf("config/calib_%02d.yaml", k)
			src := filepath.Join(c.HubRoot, rel)
			dst := filepath.Join(root, rel)
			if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
				return err
			}
			st, err := os.Stat(src)
			if err != nil {
				return err
			}
			if err := copyPrefix(src, dst, st.Size()); err != nil {
				return err
			}
			if k%4 == 0 {
				// Same size, different content (a recalibration).
				extra, err := os.OpenFile(dst, os.O_RDWR, 0o644)
				if err != nil {
					return err
				}
				off := rr.Int63n(st.Size())
				buf := rr.BytesN(256)
				if _, err := extra.WriteAt(buf, off); err != nil {
					extra.Close()
					return err
				}
				extra.Close()
			}
		}
		// Robot-local extras: a scratch file and a stale log.
		if err := os.MkdirAll(filepath.Join(root, "tmp"), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(root, "tmp", "upload-buffer.tmp"), []byte("scratch data from the robot\n"), 0o644); err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Join(root, "logs"), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(root, "logs", "last_night.log"), []byte("patrol ok\n"), 0o644); err != nil {
			return err
		}
	}
	return nil
}

func copyPrefix(src, dst string, n int64) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	buf := make([]byte, 1<<20)
	left := n
	for left > 0 {
		k := int64(len(buf))
		if k > left {
			k = left
		}
		m, err := in.Read(buf[:k])
		if m > 0 {
			if _, err := out.Write(buf[:m]); err != nil {
				out.Close()
				return err
			}
			left -= int64(m)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			out.Close()
			return err
		}
	}
	if err := out.Sync(); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

// LayoutFromDir derives a Layout matching a hub directory already on disk,
// so the UI can edit an existing corpus without knowing how it was made.
func LayoutFromDir(hubRoot string) Layout {
	lay := Layout{}
	entries, _ := os.ReadDir(filepath.Join(hubRoot, "maps"))
	for _, e := range entries {
		if !e.IsDir() {
			lay.Maps++
		}
	}
	if lay.Maps == 0 {
		lay.Maps = 1
	}
	entries, _ = os.ReadDir(filepath.Join(hubRoot, "models"))
	maxMB := int64(32)
	for _, e := range entries {
		if info, err := e.Info(); err == nil {
			if mb := info.Size() >> 20; mb > maxMB {
				maxMB = mb
			}
		}
	}
	lay.ModelMB = int(maxMB)
	entries, _ = os.ReadDir(filepath.Join(hubRoot, "config"))
	lay.SmallN = len(entries)
	lay.Robots = 3
	lay.RobotMapMB = int(maxMB / 2)
	if lay.RobotMapMB > 8 {
		lay.RobotMapMB = 8
	}
	return lay
}

// Round is one edit round applied to the hub between syncs.
type Round struct {
	Index int      `json:"index"`
	Seed  int64    `json:"seed"`
	Ops   []string `json:"ops"`   // human-readable description per op
	Bytes int64    `json:"bytes"` // bytes written by this round
}

// Mutate applies the day's edits to the hub directory: an insert in the middle
// of a map, a deletion in another, a rewrite, an append, a rename, a batch of
// small-file changes, and a model bump that resembles the previous model.
//
// Mutations are seeded per round and per operation so a test can reproduce the
// exact edit sequence with the same seed. They are applied atomically
// (write .synctmp, rename) where the size changes, so a sync running at the
// same time never sees a torn file — the self-test's "source edits during sync"
// instead writes via the atomic helper below.
func Mutate(c *Corpus, round int, seed int64, lay Layout) (*Round, error) {
	r := rng.New(uint64(seed) + uint64(round)*0x9e3779b97f4a7c15 + 1)
	out := &Round{Index: round, Seed: seed}
	hub := c.HubRoot

	// Insert 4 KB at 60% of a map.
	mapRel := filepath.Join(hub, fmt.Sprintf("maps/gallery_%02d.pcd", round%lay.Maps))
	if err := insertAt(mapRel, 0.6, r.BytesN(4096), r); err != nil {
		return nil, err
	}
	out.Ops = append(out.Ops, fmt.Sprintf("insert 4 KiB at 60%% of %s", filepath.Base(mapRel)))
	// Delete 2 KB at 30% of the next map.
	mapRel2 := filepath.Join(hub, fmt.Sprintf("maps/gallery_%02d.pcd", (round+1)%lay.Maps))
	if err := deleteAt(mapRel2, 0.3, 2048, r); err != nil {
		return nil, err
	}
	out.Ops = append(out.Ops, fmt.Sprintf("delete 2 KiB at 30%% of %s", filepath.Base(mapRel2)))
	// Rewrite 8 KB at a random position of the perception model.
	modelRel := filepath.Join(hub, "models/perception.onnx")
	if err := rewriteAt(modelRel, r.Float64(), r.BytesN(8192), r); err != nil {
		return nil, err
	}
	out.Ops = append(out.Ops, "rewrite 8 KiB of models/perception.onnx")
	// Append 64 KiB to the route index.
	idxRel := filepath.Join(hub, "routes/index.json")
	if err := appendBytes(idxRel, r.BytesN(64<<10)); err != nil {
		return nil, err
	}
	out.Ops = append(out.Ops, "append 64 KiB to routes/index.json")
	// Rename a config file and replace it with a slightly different one.
	from := filepath.Join(hub, "config/calib_03.yaml")
	to := filepath.Join(hub, "config/calib_03.yaml.bak")
	if _, err := os.Stat(from); err == nil {
		_ = os.Remove(to)
		if err := os.Rename(from, to); err != nil {
			return nil, err
		}
		out.Ops = append(out.Ops, "rename config/calib_03.yaml -> .bak")
	}
	// Batch of small-file edits.
	rr := rng.New(uint64(out.Seed) + 0xabcd)
	n := 25
	var smallBytes int64
	for k := 0; k < n; k++ {
		rel := fmt.Sprintf("config/calib_%02d.yaml", rr.Intn(lay.SmallN))
		path := filepath.Join(hub, rel)
		st, err := os.Stat(path)
		if err != nil {
			continue
		}
		sz := rr.Int63n(st.Size() + 1)
		if sz > 300 {
			sz = 300
		}
		if err := rewriteAt(path, r.Float64(), rr.BytesN(int(sz)+8), rr); err != nil {
			return nil, err
		}
		smallBytes += sz
	}
	out.Ops = append(out.Ops, fmt.Sprintf("edit %d small config files (%d B)", n, smallBytes))
	// New model version that resembles the old one: same weights with a small
	// fine-tune. This is requirement 5's shape.
	if err := EditLike(filepath.Join(hub, "models/perception.onnx"), filepath.Join(hub, "models/perception_v2.onnx"), 0.02, r); err != nil {
		return nil, err
	}
	out.Ops = append(out.Ops, "derive models/perception_v2.onnx from v1 (2% fine-tune)")
	// Track file state.
	if err := RefreshRows(c); err != nil {
		return nil, err
	}
	return out, nil
}

// EditLike copies src to dst applying a small scattered diff (proportion of
// bytes), so dst resembles src strongly. It is how a fine-tuned model lands.
func EditLike(src, dst string, proportion float64, r *rng.Rand) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	st, err := in.Stat()
	if err != nil {
		in.Close()
		return err
	}
	// Copy to a temp file first, then flip a few scattered ranges.
	tmp := dst + ".synctmp"
	out, err := os.Create(tmp)
	if err != nil {
		in.Close()
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		in.Close()
		out.Close()
		return err
	}
	in.Close()
	edits := int(float64(st.Size()) * proportion / 4096)
	if edits < 1 {
		edits = 1
	}
	for i := 0; i < edits; i++ {
		off := r.Int63n(st.Size() - 4096)
		if _, err := out.WriteAt(r.BytesN(4096), off); err != nil {
			out.Close()
			return err
		}
	}
	if err := out.Sync(); err != nil {
		out.Close()
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, dst)
}

func insertAt(path string, frac float64, ins []byte, r *rng.Rand) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	off := int(float64(len(data)) * frac)
	if off > len(data) {
		off = len(data)
	}
	nb := make([]byte, 0, len(data)+len(ins))
	nb = append(nb, data[:off]...)
	nb = append(nb, ins...)
	nb = append(nb, data[off:]...)
	return writeAtomic(path, nb)
}

func deleteAt(path string, frac float64, n int64, r *rng.Rand) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	off := int(float64(len(data)) * frac)
	end := off + int(n)
	if end > len(data) {
		end = len(data)
	}
	nb := append(append([]byte(nil), data[:off]...), data[end:]...)
	return writeAtomic(path, nb)
}

func rewriteAt(path string, frac float64, chunk []byte, r *rng.Rand) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return err
	}
	off := int64(float64(st.Size()) * frac)
	if off+int64(len(chunk)) > st.Size() {
		off = st.Size() - int64(len(chunk))
	}
	if off < 0 {
		off = 0
	}
	n := int64(len(chunk))
	if n > st.Size()-off {
		n = st.Size() - off
	}
	if _, err := f.WriteAt(chunk[:n], off); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func appendBytes(path string, b []byte) error {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func writeAtomic(path string, b []byte) error {
	tmp := path + ".synctmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// RefreshRows re-walks the hub and records sizes and hashes.
func RefreshRows(c *Corpus) error {
	var rows []File
	err := filepath.Walk(c.HubRoot, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(c.HubRoot, path)
		if err != nil {
			return err
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		h := sha256.New()
		_, err = io.Copy(h, f)
		f.Close()
		if err != nil {
			return err
		}
		var sum [32]byte
		copy(sum[:], h.Sum(nil))
		rows = append(rows, File{Path: filepath.ToSlash(rel), Size: info.Size(), Sum: fmt.Sprintf("%x", sum)})
		return nil
	})
	c.Rows = rows
	return err
}

// SeedStamp returns a deterministic "current time" for reporting.
func SeedStamp(seed int64) time.Time { return time.Unix(1700000000+seed%100000, 0) }
