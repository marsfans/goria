package main

// 针对三组修正的回归测试:
// 1) 输出路径收敛到保存目录 (safeRel / outPath)
// 2) 分片响应区间校验 (代理/镜像返回 200 或错误 Content-Range 时必须失败)
// 3) 校验语义 (已存在文件要复核 checksum, 校验失败不得在下一次重跑时静默成功)

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestSafeRel(t *testing.T) {
	cases := []struct{ in, want string }{
		{"file.zip", "file.zip"},
		{"sub/dir/file.zip", filepath.Join("sub", "dir", "file.zip")},
		{"/etc/passwd", filepath.Join("etc", "passwd")},
		{"../../etc/passwd", filepath.Join("etc", "passwd")},
		{`..\..\evil.exe`, "evil.exe"},
		{"a/../../b", "b"},
		{"./x/../y", "y"},
		{"..", ""},
		{"", ""},
		{"...", "..."},
		{"a..b", "a..b"},
		{`a\b.txt`, filepath.Join("a", "b.txt")},
	}
	for _, c := range cases {
		if got := safeRel(c.in); got != c.want {
			t.Errorf("safeRel(%q) = %q, 期望 %q", c.in, got, c.want)
		}
	}
}

func TestOutPathStaysInsideDir(t *testing.T) {
	dir := t.TempDir()
	absDir, err := filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"../../escape.zip", "/etc/evil", `..\..\evil.exe`, "a/../../b", "sub/x.zip"} {
		opt := &Options{Dir: dir, CreateDirs: true}
		out, err := outPath(opt, name)
		if err != nil {
			t.Fatalf("%q: %v", name, err)
		}
		absOut, err := filepath.Abs(out)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(absOut, absDir+string(filepath.Separator)) {
			t.Fatalf("%q 逃出保存目录: %s", name, out)
		}
	}
	if _, err := outPath(&Options{Dir: dir}, ".."); err == nil {
		t.Fatal("纯 .. 的名字应报错")
	}
}

// 镜像对分片请求返回 200 (忽略 Range) / 错误区间 / 缺 Content-Range 时必须报错,
// 不能把整文件写到段偏移处损坏输出
func TestFetchSegmentRejectsBadRange(t *testing.T) {
	content := []byte("0123456789abcdefghij")
	for _, mode := range []string{"200", "wrong", "nocr"} {
		mode := mode
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Range") == "bytes=0-0" { // 探测请求: 谎称支持 Range
				w.Header().Set("Content-Range", "bytes 0-0/20")
				w.WriteHeader(http.StatusPartialContent)
				w.Write(content[:1])
				return
			}
			switch mode {
			case "200":
				w.Write(content) // 忽略 Range, 返回 200 整文件
			case "wrong":
				w.Header().Set("Content-Range", "bytes 0-9/20")
				w.WriteHeader(http.StatusPartialContent)
				w.Write(content[:10])
			case "nocr":
				w.WriteHeader(http.StatusPartialContent)
				w.Write(content[4:10])
			}
		}))
		dir := t.TempDir()
		ui := NewUI(true)
		opt := &Options{Dir: dir, Split: 4, Retries: 0}
		if err := DownloadHTTP(context.Background(), srv.URL+"/f.bin", opt, dlTask(ui), ui); err == nil {
			t.Fatalf("模式 %s: 区间不符不应成功", mode)
		}
		srv.Close()
	}
}

func TestChecksumOnRerunAndRepair(t *testing.T) {
	content := []byte("stable-content")
	sum := sha256.Sum256(content)
	good := "sha256=" + hex.EncodeToString(sum[:])
	bad := "sha256=" + strings.Repeat("ab", 32)
	srv := httptest.NewServer(serveContentHandler(content, time.Now()))
	defer srv.Close()
	ui := NewUI(true)
	dir := t.TempDir()
	out := filepath.Join(dir, "file.bin")
	url := srv.URL + "/file.bin"

	// 1) 首次下载 + 校验通过
	if err := DownloadHTTP(context.Background(), url, &Options{Dir: dir, Checksum: good}, dlTask(ui), ui); err != nil {
		t.Fatalf("首次下载失败: %v", err)
	}
	// 2) 重跑: 已存在且校验通过 → 跳过成功
	if err := DownloadHTTP(context.Background(), url, &Options{Dir: dir, Checksum: good}, dlTask(ui), ui); err != nil {
		t.Fatalf("已存在且校验通过应跳过: %v", err)
	}
	// 3) 人工损坏 (同长度) → 校验失败 → 重新下载修复
	if err := os.WriteFile(out, []byte("STABLE-CONTENT"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := DownloadHTTP(context.Background(), url, &Options{Dir: dir, Checksum: good}, dlTask(ui), ui); err != nil {
		t.Fatalf("损坏文件应重新下载并成功: %v", err)
	}
	if b, _ := os.ReadFile(out); string(b) != string(content) {
		t.Fatalf("损坏文件未被修复: %q", b)
	}
	// 4) 错误 checksum: 每次都报错, 重跑也不许静默成功
	for i := 0; i < 2; i++ {
		if err := DownloadHTTP(context.Background(), url, &Options{Dir: dir, Checksum: bad}, dlTask(ui), ui); err == nil {
			t.Fatalf("第 %d 次: 错误 checksum 应报错", i+1)
		}
	}
}

func TestSegmentedChecksumOnRerun(t *testing.T) {
	content := []byte("0123456789")
	sum := sha256.Sum256(content)
	good := "sha256=" + hex.EncodeToString(sum[:])
	bad := "sha256=" + strings.Repeat("cd", 32)
	dir := t.TempDir()
	ui := NewUI(true)
	out := filepath.Join(dir, "f.bin")

	run := func(checksum string) error {
		fetch := func(ctx context.Context, fh *os.File, s *Segment, mu *sync.Mutex) error {
			mu.Lock()
			off := s.Start + s.Done
			mu.Unlock()
			end := s.End
			if end < 0 || end >= int64(len(content)) {
				end = int64(len(content)) - 1
			}
			if off > end {
				return nil
			}
			n, err := fh.WriteAt(content[off:end+1], off)
			if err != nil {
				return err
			}
			mu.Lock()
			s.Done += int64(n)
			mu.Unlock()
			return nil
		}
		opt := &Options{Dir: dir, Checksum: checksum, Split: 1}
		return runSegmentedDownload(context.Background(), "ftp://example/f.bin", "f.bin",
			int64(len(content)), "", opt, dlTask(ui), ui, fetch)
	}
	if err := run(good); err != nil {
		t.Fatalf("首次下载失败: %v", err)
	}
	if err := run(good); err != nil {
		t.Fatalf("已存在且校验通过应跳过: %v", err)
	}
	if err := os.WriteFile(out, []byte("XXXXXXXXXX"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(good); err != nil {
		t.Fatalf("损坏文件应重新下载并成功: %v", err)
	}
	if b, _ := os.ReadFile(out); string(b) != string(content) {
		t.Fatalf("损坏文件未被修复: %q", b)
	}
	for i := 0; i < 2; i++ {
		if err := run(bad); err == nil {
			t.Fatalf("第 %d 次: 错误 checksum 应报错", i+1)
		}
	}
}
