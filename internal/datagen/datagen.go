// Package datagen 用固定种子生成模拟的管廊点云地图和识别模型文件,
// 并对它们做各种修改(插入/删除/改写/追加/改名/批量小文件修改),
// 供自测和演示使用。
package datagen

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
)

// Generate 在 dir 下生成一批模拟文件(总量约 315MB * scale)。
func Generate(dir string, seed int64, scale float64) error {
	rng := rand.New(rand.NewSource(seed))
	mb := func(n float64) int64 { return int64(n * 1024 * 1024 * scale) }
	big := []struct {
		path string
		size int64
	}{
		{"maps/level1.pcd", mb(90)},
		{"maps/level2.pcd", mb(70)},
		{"maps/level3.pcd", mb(50)},
		{"models/detector_v1.bin", mb(60)},
		{"models/segment_v1.bin", mb(40)},
		{"cache/temp.dat", mb(5)}, // 被排除规则忽略
	}
	for _, f := range big {
		if err := writeRandom(filepath.Join(dir, filepath.FromSlash(f.path)), f.size, rng); err != nil {
			return err
		}
	}
	for i := 0; i < 150; i++ {
		p := fmt.Sprintf("config/site_%03d.json", i)
		if err := writeRandom(filepath.Join(dir, filepath.FromSlash(p)), int64(2000+rng.Intn(18000)), rng); err != nil {
			return err
		}
	}
	return nil
}

func writeRandom(path string, size int64, rng *rand.Rand) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	buf := make([]byte, 1<<20)
	rem := size
	for rem > 0 {
		n := int64(len(buf))
		if rem < n {
			n = rem
		}
		rng.Read(buf[:n])
		if _, err := f.Write(buf[:n]); err != nil {
			return err
		}
		rem -= n
	}
	return nil
}

func randBytes(rng *rand.Rand, n int) []byte {
	b := make([]byte, n)
	rng.Read(b)
	return b
}

func readFile(path string) []byte {
	b, err := os.ReadFile(path)
	if err != nil {
		panic(err)
	}
	return b
}

func writeFile(path string, b []byte) {
	if err := os.WriteFile(path, b, 0o644); err != nil {
		panic(err)
	}
}

// insertAt 在 pos 处插入数据。
func insertAt(path string, pos int64, data []byte) {
	b := readFile(path)
	if pos > int64(len(b)) {
		pos = int64(len(b))
	}
	out := make([]byte, 0, len(b)+len(data))
	out = append(out, b[:pos]...)
	out = append(out, data...)
	out = append(out, b[pos:]...)
	writeFile(path, out)
}

// deleteSpan 删除 [pos, pos+n) 的内容。
func deleteSpan(path string, pos, n int64) {
	b := readFile(path)
	if pos >= int64(len(b)) {
		return
	}
	if pos+n > int64(len(b)) {
		n = int64(len(b)) - pos
	}
	out := make([]byte, 0, len(b)-int(n))
	out = append(out, b[:pos]...)
	out = append(out, b[pos+n:]...)
	writeFile(path, out)
}

// rewriteSpan 用随机数据改写 [pos, pos+n)。
func rewriteSpan(path string, pos, n int64, rng *rand.Rand) {
	b := readFile(path)
	if pos >= int64(len(b)) {
		return
	}
	if pos+n > int64(len(b)) {
		n = int64(len(b)) - pos
	}
	rng.Read(b[pos : pos+n])
	writeFile(path, b)
}

// MutateBig 对中心目录做一轮"地图/模型更新":
// 中间插入、中间删除、局部改写、追加、改名、批量小文件修改、
// 以及发布一个与旧版很像的新版模型文件。返回变更描述。
func MutateBig(dir string, seed int64) []string {
	rng := rand.New(rand.NewSource(seed))
	j := func(p string) string { return filepath.Join(dir, filepath.FromSlash(p)) }
	var log []string
	sizeOf := func(p string) int64 {
		st, err := os.Stat(j(p))
		if err != nil {
			return 0
		}
		return st.Size()
	}

	// 1. level1 中间插入 2MB(后面的内容整体后移, 考验滚动对齐)
	insertAt(j("maps/level1.pcd"), sizeOf("maps/level1.pcd")*3/10, randBytes(rng, 2*1024*1024))
	log = append(log, "maps/level1.pcd: 中间插入 2MB")
	// 2. level1 另一处改写 1MB
	rewriteSpan(j("maps/level1.pcd"), sizeOf("maps/level1.pcd")*7/10, 1*1024*1024, rng)
	log = append(log, "maps/level1.pcd: 局部改写 1MB")
	// 3. level2 中间删掉 5MB
	deleteSpan(j("maps/level2.pcd"), sizeOf("maps/level2.pcd")/2, 5*1024*1024)
	log = append(log, "maps/level2.pcd: 中间删除 5MB")
	// 4. level3 末尾追加 3MB
	insertAt(j("maps/level3.pcd"), 1<<62, randBytes(rng, 3*1024*1024))
	log = append(log, "maps/level3.pcd: 末尾追加 3MB")
	// 5. 模型改名(机器人本地只有旧名字的文件)
	os.Rename(j("models/segment_v1.bin"), j("models/segment_v1_1.bin"))
	log = append(log, "models/segment_v1.bin -> models/segment_v1_1.bin (改名)")
	// 6. 发布新版模型 detector_v2.bin: 与 v1 很像(改写约 10% + 中间插入 1MB)
	v1 := readFile(j("models/detector_v1.bin"))
	v2 := make([]byte, len(v1))
	copy(v2, v1)
	span := int64(len(v2)) / 100
	if span < 1024 {
		span = 1024
	}
	for i := 0; i < 10; i++ {
		off := rng.Int63n(int64(len(v2)) - span)
		rng.Read(v2[off : off+span])
	}
	writeFile(j("models/detector_v2.bin"), v2)
	insertAt(j("models/detector_v2.bin"), int64(len(v2)/2), randBytes(rng, 1*1024*1024))
	log = append(log, "models/detector_v2.bin: 新文件, 内容与 detector_v1.bin 约 88% 相同")
	// 7. 删掉一个小文件
	os.Remove(j("config/site_010.json"))
	log = append(log, "config/site_010.json: 删除")
	// 8. 批量修改 30 个小文件
	for i := 0; i < 30; i++ {
		p := j(fmt.Sprintf("config/site_%03d.json", 20+i))
		b := readFile(p)
		off := rng.Intn(len(b) - 200)
		rng.Read(b[off : off+200])
		writeFile(p, b)
	}
	log = append(log, "config/site_020..049.json: 批量小文件修改")
	// 9. 修改被排除的文件(同步应当忽略它)
	rewriteSpan(j("cache/temp.dat"), 0, 1024*1024, rng)
	log = append(log, "cache/temp.dat: 修改(命中排除规则, 不应同步)")
	return log
}

// MutateSmall 做一次小的随机修改(模拟同步过程中源文件还在被改)。
func MutateSmall(dir string, rng *rand.Rand) {
	// 80% 改一个小配置文件, 20% 给某张地图追加一点数据
	if rng.Float64() < 0.8 {
		p := filepath.Join(dir, "config", fmt.Sprintf("site_%03d.json", rng.Intn(150)))
		b, err := os.ReadFile(p)
		if err != nil || len(b) < 600 {
			return
		}
		off := rng.Intn(len(b) - 512)
		rng.Read(b[off : off+512])
		os.WriteFile(p, b, 0o644)
	} else {
		p := filepath.Join(dir, "maps", fmt.Sprintf("level%d.pcd", 1+rng.Intn(3)))
		b, err := os.ReadFile(p)
		if err != nil {
			return
		}
		extra := make([]byte, 256*1024)
		rng.Read(extra)
		os.WriteFile(p, append(b, extra...), 0o644)
	}
}
