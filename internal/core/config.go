package core

import (
	"encoding/json"
	"fmt"
	"os"
)

// Config 同步配置, 存于 JSON 文件, 每轮同步前重新读取,
// 因此排除规则等修改后下一轮同步即生效。
type Config struct {
	CenterDir    string   `json:"centerDir"`    // 中心机房目录
	RobotDirs    []string `json:"robotDirs"`    // 各机器人目录
	ChunkSize    int      `json:"chunkSize"`    // 切块大小, 0=按文件大小自动选择
	BandwidthBps int64    `json:"bandwidthBps"` // 每台机器人链路限速(字节/秒)
	DropProb     float64  `json:"dropProb"`     // 每次传输的断网概率
	Exclude      []string `json:"exclude"`      // 排除规则(路径通配符, 支持 **)
	DeleteExtra  bool     `json:"deleteExtra"`  // 机器人本地多出来的文件: true=删除, false=保留
}

// LoadConfig 从 JSON 文件读取配置。
func LoadConfig(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Config
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, fmt.Errorf("解析配置 %s: %w", path, err)
	}
	return &c, nil
}

// SaveConfig 把配置写回 JSON 文件。
func SaveConfig(path string, c *Config) error {
	b, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}
