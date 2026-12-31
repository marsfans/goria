package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
)

type BTClient struct {
	c   *torrent.Client
	opt *Options
}

func NewBTClient(opt *Options) (*BTClient, error) {
	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = opt.Dir
	cfg.ListenPort = opt.BTListen
	cfg.Seed = opt.SeedRatio > 0
	c, err := torrent.NewClient(cfg)
	if err != nil {
		return nil, err
	}
	return &BTClient{c: c, opt: opt}, nil
}

func (b *BTClient) Close() { b.c.Close() }

// parseFileSelection 解析 --select-files 规格: 逗号分隔的文件序号 (从 0 开始)
// 或闭区间 (如 0,3-5,7-); "a-" 表示 a 到最后一个文件。
// 空串返回 (nil, nil) 表示下载全部。n < 0 表示文件总数未知, 只校验语法不校验范围。
func parseFileSelection(spec string, n int) (map[int]bool, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil, nil
	}
	sel := map[int]bool{}
	parseIdx := func(s string) (int, error) {
		if s == "" {
			return 0, fmt.Errorf("无效的 --select-files 规格 %q", spec)
		}
		v, err := strconv.Atoi(s)
		if err != nil || v < 0 {
			return 0, fmt.Errorf("无效的文件序号 %q (需为 >= 0 的整数)", s)
		}
		return v, nil
	}
	for _, part := range strings.Split(spec, ",") {
		p := strings.TrimSpace(part)
		if p == "" {
			return nil, fmt.Errorf("无效的 --select-files 规格 %q: 存在空项", spec)
		}
		lo, hi := p, p
		open := false
		if i := strings.Index(p, "-"); i >= 0 {
			lo, hi = strings.TrimSpace(p[:i]), strings.TrimSpace(p[i+1:])
			if strings.Contains(hi, "-") {
				return nil, fmt.Errorf("无效的文件区间 %q", p)
			}
			if hi == "" {
				open = true // a- : 到最后一个文件
			}
		}
		start, err := parseIdx(lo)
		if err != nil {
			return nil, err
		}
		end := start
		if open {
			if n < 0 {
				// 仅校验语法: 无法展开, 只需保证起点合法
				continue
			}
			end = n - 1
		} else {
			if end, err = parseIdx(hi); err != nil {
				return nil, err
			}
		}
		if end < start {
			return nil, fmt.Errorf("无效的文件区间 %q: 结束序号小于起始序号", p)
		}
		if n >= 0 {
			if start >= n {
				return nil, fmt.Errorf("文件序号 %d 超出范围 (共有 %d 个文件, 序号从 0 开始)", start, n)
			}
			if end >= n {
				return nil, fmt.Errorf("文件序号 %d 超出范围 (共有 %d 个文件, 序号从 0 开始)", end, n)
			}
			for i := start; i <= end; i++ {
				sel[i] = true
			}
		}
	}
	if len(sel) == 0 && n >= 0 {
		return nil, fmt.Errorf("--select-files %q 未选中任何文件", spec)
	}
	return sel, nil
}

func (b *BTClient) Download(ctx context.Context, src string, task *Task, ui *UI) error {
	var t *torrent.Torrent
	var err error
	if strings.HasPrefix(src, "magnet:") {
		t, err = b.c.AddMagnet(src)
	} else {
		var mi *metainfo.MetaInfo
		if mi, err = metainfo.LoadFromFile(src); err == nil {
			t, err = b.c.AddTorrent(mi)
		}
	}
	if err != nil {
		return err
	}

	task.Extra.Store("获取元数据…")
	select {
	case <-t.GotInfo():
	case <-ctx.Done():
		return ctx.Err()
	}
	task.Name = t.Name()

	// 选择性下载: 未选中的文件优先级置为 none, 不请求其分片
	files := t.Files()
	sel, err := parseFileSelection(b.opt.SelectFiles, len(files))
	if err != nil {
		t.Drop()
		return err
	}
	total := t.Length()
	if sel != nil {
		total = 0
		for i, f := range files {
			if sel[i] {
				f.Download()
				total += f.Length()
			} else {
				f.SetPriority(torrent.PiecePriorityNone)
			}
		}
	} else {
		t.DownloadAll()
	}
	task.SetTotal(total)

	selectedDone := func() int64 {
		if sel == nil {
			return t.BytesCompleted()
		}
		var n int64
		for i, f := range files {
			if sel[i] {
				n += f.BytesCompleted()
			}
		}
		return n
	}

	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			s := t.Stats()
			task.Extra.Store(fmt.Sprintf("peers %d/%d", s.ActivePeers, s.TotalPeers))
			cur := selectedDone()
			task.SetDone(cur)
			if cur >= total {
				ui.Success("%s", task.Name)
				return b.seed(ctx, t, task, ui, total)
			}
		}
	}
}

// 做种直到达到分享率 (ref 为本次下载选中的总字节数, 避免 0 长度种子除零)
func (b *BTClient) seed(ctx context.Context, t *torrent.Torrent, task *Task, ui *UI, ref int64) error {
	if b.opt.SeedRatio <= 0 || ref <= 0 {
		t.Drop()
		return nil
	}
	ui.Info("%s 做种中, 目标分享率 %.2f", task.Name, b.opt.SeedRatio)
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
			s := t.Stats()
			up := s.BytesWrittenData.Int64()
			ratio := float64(up) / float64(ref)
			task.Extra.Store(fmt.Sprintf("做种 ratio %.2f", ratio))
			if ratio >= b.opt.SeedRatio {
				t.Drop()
				return nil
			}
		}
	}
}
