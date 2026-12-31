package main

// 第三组新增功能的测试:
// 1) --select-files 解析 (序号/区间/开区间/错误)
// 2) --write-log 输出 JSON 结果报告 (成功/失败/父目录创建)
// 3) BT 选择性下载端到端 (本地 seeder, 只下选中文件)

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
)

func TestParseFileSelection(t *testing.T) {
	valid := []struct {
		spec string
		n    int
		want map[int]bool
	}{
		{"", 5, nil},
		{"0", 5, map[int]bool{0: true}},
		{"1,3-5", 6, map[int]bool{1: true, 3: true, 4: true, 5: true}},
		{"2-", 4, map[int]bool{2: true, 3: true}},
		{" 0 , 2-3 ", 4, map[int]bool{0: true, 2: true, 3: true}},
		{"3,3,1-2", 5, map[int]bool{1: true, 2: true, 3: true}},
		{"4", 5, map[int]bool{4: true}},
	}
	for _, tc := range valid {
		got, err := parseFileSelection(tc.spec, tc.n)
		if err != nil {
			t.Errorf("parseFileSelection(%q, %d) 报错: %v", tc.spec, tc.n, err)
			continue
		}
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("parseFileSelection(%q, %d) = %v, 期望 %v", tc.spec, tc.n, got, tc.want)
		}
	}

	// 只校验语法时 (n<0) 不应因范围报错, 但明显写错的仍要报错
	for _, spec := range []string{"0", "3-5", "2-"} {
		if _, err := parseFileSelection(spec, -1); err != nil {
			t.Errorf("语法校验不应拒绝 %q: %v", spec, err)
		}
	}

	invalid := []struct {
		spec string
		n    int
	}{
		{"abc", 5},
		{"1,a", 5},
		{"-1", 5},
		{"1-", 0},
		{"3-1", 5},
		{"5", 5},
		{"2-6", 5},
		{"1,,2", 5},
		{"0-1-2", 5},
	}
	for _, tc := range invalid {
		if _, err := parseFileSelection(tc.spec, tc.n); err == nil {
			t.Errorf("parseFileSelection(%q, %d) 应报错", tc.spec, tc.n)
		}
	}
	if _, err := parseFileSelection("5", -1); err != nil {
		t.Errorf("语法校验 n<0 时应允许未展开的范围: %v", err)
	}
}

func TestWriteLogReport(t *testing.T) {
	content := []byte("write-log-payload-0123456789")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/ok.bin") {
			http.ServeContent(w, r, "ok.bin", time.Now(), bytes.NewReader(content))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	dir := t.TempDir()
	logPath := filepath.Join(dir, "reports", "run.json")
	opt := &Options{Dir: filepath.Join(dir, "dl"), Quiet: true, Split: 1, Retries: 0, MaxJobs: 2, WriteLog: logPath}
	jobs := []job{
		{src: srv.URL + "/ok.bin", opt: opt},
		{src: srv.URL + "/missing.bin", opt: opt},
	}
	err := runJobs(opt, jobs)
	if err == nil {
		t.Fatal("有失败任务时应返回错误")
	}

	b, rerr := os.ReadFile(logPath)
	if rerr != nil {
		t.Fatalf("读取结果日志失败: %v", rerr)
	}
	var rep runReport
	if jerr := json.Unmarshal(b, &rep); jerr != nil {
		t.Fatalf("结果日志不是合法 JSON: %v\n%s", jerr, b)
	}
	if rep.Total != 2 || rep.Succeeded != 1 || rep.Failed != 1 {
		t.Fatalf("汇总计数错误: total=%d succeeded=%d failed=%d", rep.Total, rep.Succeeded, rep.Failed)
	}
	if rep.StartedAt.IsZero() || rep.FinishedAt.IsZero() || rep.FinishedAt.Before(rep.StartedAt) {
		t.Fatalf("时间字段异常: %v / %v", rep.StartedAt, rep.FinishedAt)
	}
	if rep.Interrupted {
		t.Fatal("正常结束不应标记 interrupted")
	}

	byURI := map[string]taskResult{}
	for _, r := range rep.Results {
		byURI[r.URI] = r
	}
	ok := byURI[srv.URL+"/ok.bin"]
	if ok.State != "done" || ok.Bytes != int64(len(content)) || ok.Total != int64(len(content)) {
		t.Fatalf("成功任务结果异常: %+v", ok)
	}
	if ok.GID != gidOf(ok.URI) || ok.Kind != "HTTP" || ok.Error != "" {
		t.Fatalf("成功任务字段异常: %+v", ok)
	}
	bad := byURI[srv.URL+"/missing.bin"]
	if bad.State != "failed" || bad.Error == "" {
		t.Fatalf("失败任务结果异常: %+v", bad)
	}
}

// TestBTSelectiveDownload: 用本地做种客户端验证 --select-files 只下载选中文件
func TestBTSelectiveDownload(t *testing.T) {
	seedDir := t.TempDir()
	rootName := "pack"
	root := filepath.Join(seedDir, rootName)
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	const piece = 16 << 10
	// 两个文件各占整数个分片, 避免边界分片重叠干扰断言
	dataA := bytes.Repeat([]byte("A"), piece)
	dataB := bytes.Repeat([]byte("B"), 2*piece)
	if err := os.WriteFile(filepath.Join(root, "a.bin"), dataA, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "b.bin"), dataB, 0o644); err != nil {
		t.Fatal(err)
	}

	info := metainfo.Info{PieceLength: piece}
	if err := info.BuildFromFilePath(root); err != nil {
		t.Fatal(err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatal(err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	mi.SetDefaults()
	torrentPath := filepath.Join(t.TempDir(), "pack.torrent")
	fh, err := os.Create(torrentPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := mi.Write(fh); err != nil {
		t.Fatal(err)
	}
	fh.Close()

	// 做种端: 关闭 DHT/tracker/端口映射, 全靠本地直连
	seedCfg := torrent.TestingConfig(t)
	seedCfg.MaxAllocPeerRequestDataPerConn = 1 << 20
	seedCfg.Seed = true
	seedCfg.DataDir = seedDir
	seeder, err := torrent.NewClient(seedCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer seeder.Close()
	st, _, err := seeder.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(mi))
	if err != nil {
		t.Fatal(err)
	}
	st.VerifyData()
	select {
	case <-st.GotInfo():
	case <-time.After(10 * time.Second):
		t.Fatal("做种端获取元数据超时")
	}

	dlDir := t.TempDir()
	dlCfg := torrent.TestingConfig(t)
	dlCfg.MaxAllocPeerRequestDataPerConn = 1 << 20
	dlCfg.DataDir = dlDir
	leecher, err := torrent.NewClient(dlCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer leecher.Close()

	opt := &Options{Dir: dlDir, SelectFiles: "0"}
	bt := &BTClient{c: leecher, opt: opt}

	// 先加入种子并直连做种端, 再交给 Download (AddTorrent 对同 info hash 幂等)
	lt, err := leecher.AddTorrent(mi)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-lt.GotInfo():
	case <-time.After(10 * time.Second):
		t.Fatal("下载端获取元数据超时")
	}
	lt.AddClientPeer(seeder)

	ui := NewUI(true)
	task := ui.NewTask("pack", " BT")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := bt.Download(ctx, torrentPath, task, ui); err != nil {
		t.Fatalf("选择性下载失败: %v", err)
	}

	got, err := os.ReadFile(filepath.Join(dlDir, rootName, "a.bin"))
	if err != nil {
		t.Fatalf("选中文件未下载: %v", err)
	}
	if !bytes.Equal(got, dataA) {
		t.Fatal("选中文件内容不正确")
	}
	// 未选中的文件不应下载到数据 (可能不创建, 或只是 0 长度占位)
	if st, err := os.Stat(filepath.Join(dlDir, rootName, "b.bin")); err == nil && st.Size() != 0 {
		t.Fatalf("未选中的文件被下载了 %d 字节", st.Size())
	}
	if total := task.total.Load(); total != int64(len(dataA)) {
		t.Fatalf("任务总量应为选中文件大小 %d, 实为 %d", len(dataA), total)
	}
	if task.done.Load() != int64(len(dataA)) {
		t.Fatalf("任务进度异常: done=%d, 期望 %d", task.done.Load(), len(dataA))
	}

	// 越界序号应明确报错, 且不进入下载循环
	bad := &Options{Dir: dlDir, SelectFiles: "9"}
	btBad := &BTClient{c: leecher, opt: bad}
	taskBad := ui.NewTask("pack-bad", " BT")
	if err := btBad.Download(ctx, torrentPath, taskBad, ui); err == nil || !strings.Contains(err.Error(), "超出范围") {
		t.Fatalf("越界选择应报错, 实得: %v", err)
	}
}
