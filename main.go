// 管廊机器人地图/模型同步工具。
//
// 一个进程里同时跑中心机房和多台机器人, 之间用限速、可断网的模拟链路连接。
// 只传输真正变化的部分(滚动校验和差分), 网页实时展示同步情况。
//
// 用法:
//
//	pipesync -mode demo      启动演示(自动生成模拟数据 + 网页监控)
//	pipesync -mode selftest  运行端到端自测
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"pipesync/internal/core"
	"pipesync/internal/datagen"
	"pipesync/internal/selftest"
	"pipesync/internal/web"
)

func main() {
	mode := flag.String("mode", "demo", "demo | selftest")
	dir := flag.String("dir", "demo_data", "数据目录(demo/selftest 的工作目录)")
	webAddr := flag.String("web", ":8420", "网页监听地址(demo 模式)")
	robots := flag.Int("robots", 4, "机器人数量")
	seed := flag.Int64("seed", 42, "随机种子")
	scale := flag.Float64("scale", 1.0, "数据规模系数(1.0 约 315MB)")
	bw := flag.Int64("bw", 4<<20, "每台机器人链路限速(字节/秒, demo 默认 4MB/s)")
	drop := flag.Float64("drop", 0.03, "链路断网概率")
	interval := flag.Duration("interval", 60*time.Second, "demo 模式自动同步间隔")
	flag.Parse()

	if *mode == "selftest" {
		err := selftest.Run(selftest.Options{
			Dir:          *dir,
			Robots:       *robots,
			Seed:         *seed,
			Scale:        *scale,
			BandwidthBps: *bw,
			DropProb:     *drop,
		})
		if err != nil {
			os.Exit(1)
		}
		return
	}

	// ---- demo 模式 ----
	center := filepath.Join(*dir, "center")
	if _, err := os.Stat(center); os.IsNotExist(err) {
		fmt.Printf("首次运行, 正在生成模拟地图/模型数据 (seed=%d, scale=%.2f)...\n", *seed, *scale)
		if err := datagen.Generate(center, *seed, *scale); err != nil {
			fmt.Fprintln(os.Stderr, "生成数据失败:", err)
			os.Exit(1)
		}
		// 机器人从空目录开始, 第一轮同步即全量下发
	}
	cfgPath := filepath.Join(*dir, "config.json")
	var cfg *core.Config
	if c, err := core.LoadConfig(cfgPath); err == nil {
		cfg = c
	} else {
		var robotDirs []string
		for i := 0; i < *robots; i++ {
			robotDirs = append(robotDirs, filepath.Join(*dir, fmt.Sprintf("robot%d", i+1)))
		}
		cfg = &core.Config{
			CenterDir:    center,
			RobotDirs:    robotDirs,
			ChunkSize:    0,
			BandwidthBps: *bw,
			DropProb:     *drop,
			Exclude:      []string{"cache/*", "*.tmp"},
			DeleteExtra:  true,
		}
		core.SaveConfig(cfgPath, cfg)
	}

	mgr := core.NewManager(cfg, cfgPath)
	rng := rand.New(rand.NewSource(*seed + 100))
	srv := &web.Server{
		Mgr: mgr,
		MutateFunc: func() error {
			datagen.MutateSmall(mgr.Config().CenterDir, rng)
			return nil
		},
	}
	go func() {
		fmt.Printf("监控网页: http://localhost%s\n", *webAddr)
		if err := http.ListenAndServe(*webAddr, srv.Handler()); err != nil {
			fmt.Fprintln(os.Stderr, "web 服务退出:", err)
		}
	}()

	// 立即同步一轮, 之后按间隔自动同步(也可在网页上手动触发)
	go func() {
		for {
			sum, err := mgr.RunPass(context.Background(), false)
			if err != nil && err != core.ErrBusy {
				fmt.Fprintln(os.Stderr, "同步出错:", err)
			} else if sum != nil {
				var sent int64
				for _, rr := range sum.Robots {
					sent += rr.BytesSent
				}
				fmt.Printf("第 %d 轮同步完成: 共传输 %s, 耗时 %dms\n", sum.ID, fmtBytes(sent), sum.DurationMs)
			}
			time.Sleep(*interval)
		}
	}()

	fmt.Printf("中心目录: %s -> %d 台机器人, 限速 %s/s/台\n", cfg.CenterDir, len(cfg.RobotDirs), fmtBytes(cfg.BandwidthBps))
	select {}
}

func fmtBytes(n int64) string {
	const u = "KMGT"
	if n < 1024 {
		return fmt.Sprintf("%dB", n)
	}
	f := float64(n)
	i := -1
	for f >= 1024 && i < 3 {
		f /= 1024
		i++
	}
	return fmt.Sprintf("%.1f%cB", f, u[i])
}
