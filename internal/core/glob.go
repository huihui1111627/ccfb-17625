package core

import (
	"path"
	"path/filepath"
	"strings"
)

// MatchAny 判断相对路径 p 是否命中任意一条排除规则。
// 支持 * ? [] (path.Match) 和 ** (跨目录); 规则命中某个父目录时,
// 其下所有内容都算命中(例如 "cache" 可排除整个 cache 目录)。
func MatchAny(patterns []string, p string) bool {
	p = filepath.ToSlash(p)
	for _, pat := range patterns {
		pat = filepath.ToSlash(strings.TrimSpace(pat))
		if pat == "" {
			continue
		}
		if globMatch(pat, p) {
			return true
		}
		// 父目录命中也算命中
		segs := strings.Split(p, "/")
		for i := 1; i < len(segs); i++ {
			if globMatch(pat, strings.Join(segs[:i], "/")) {
				return true
			}
		}
	}
	return false
}

func globMatch(pat, name string) bool {
	return matchSegs(strings.Split(pat, "/"), strings.Split(name, "/"))
}

func matchSegs(ps, ns []string) bool {
	for len(ps) > 0 {
		if ps[0] == "**" {
			if len(ps) == 1 {
				return true
			}
			for i := 0; i <= len(ns); i++ {
				if matchSegs(ps[1:], ns[i:]) {
					return true
				}
			}
			return false
		}
		if len(ns) == 0 {
			return false
		}
		ok, err := path.Match(ps[0], ns[0])
		if err != nil || !ok {
			return false
		}
		ps = ps[1:]
		ns = ns[1:]
	}
	return len(ns) == 0
}
