package core

import (
	"io/fs"
	"path/filepath"
	"strings"
)

// FileMeta 一个文件的元信息。
type FileMeta struct {
	Path  string `json:"path"` // 相对路径, 以 / 分隔
	Size  int64  `json:"size"`
	Mtime int64  `json:"mtime"` // UnixNano
}

// ScanDir 扫描目录, 返回 相对路径 -> 元信息。excludes 命中的文件和目录被跳过。
func ScanDir(root string, excludes []string) (map[string]FileMeta, error) {
	out := map[string]FileMeta{}
	root = filepath.Clean(root)
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil // 跳过读不了的项
		}
		rel, rerr := filepath.Rel(root, p)
		if rerr != nil || rel == "." {
			return nil
		}
		rel = filepath.ToSlash(rel)
		base := filepath.Base(p)
		// 同步中的临时文件不参与
		if strings.HasPrefix(base, ".sync-tmp-") {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if MatchAny(excludes, rel) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil || !info.Mode().IsRegular() {
			return nil
		}
		out[rel] = FileMeta{Path: rel, Size: info.Size(), Mtime: info.ModTime().UnixNano()}
		return nil
	})
	return out, err
}
