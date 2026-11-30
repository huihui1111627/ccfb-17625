package core

import (
	"crypto/md5"
	"encoding/hex"
	"io"
	"os"
	"sync"
)

// HashCache 文件 MD5 缓存, 以 (路径, 大小, mtime) 失效。
// 用于快速判断文件是否变化, 以及生成同步报告中的校验值,
// 避免每轮同步都重算全部文件的哈希。
type HashCache struct {
	mu sync.Mutex
	m  map[string]hashEntry
}

type hashEntry struct {
	size  int64
	mtime int64
	sum   string
}

func NewHashCache() *HashCache {
	return &HashCache{m: map[string]hashEntry{}}
}

// Get 返回文件的 MD5(hex)。缓存未命中时实际计算。
func (c *HashCache) Get(path string, meta FileMeta) (string, bool) {
	c.mu.Lock()
	e, ok := c.m[path]
	c.mu.Unlock()
	if ok && e.size == meta.Size && e.mtime == meta.Mtime {
		return e.sum, true
	}
	f, err := os.Open(path)
	if err != nil {
		return "", false
	}
	h := md5.New()
	_, err = io.Copy(h, f)
	f.Close()
	if err != nil {
		return "", false
	}
	sum := hex.EncodeToString(h.Sum(nil))
	c.Put(path, meta, sum)
	return sum, true
}

// Put 写入缓存(调用方保证 sum 与该 meta 对应)。
func (c *HashCache) Put(path string, meta FileMeta, sum string) {
	c.mu.Lock()
	c.m[path] = hashEntry{size: meta.Size, mtime: meta.Mtime, sum: sum}
	c.mu.Unlock()
}
