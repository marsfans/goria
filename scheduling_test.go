package main

// 第二组调度层改动的测试:
// 1) curl 别名的层级优先级 (命令行 > 环境变量 > 配置文件, 别名不越级覆盖)
// 2) 任务去重 (重复地址只下一次) 与输出文件占用冲突
// 3) --max-connections 全局连接上限
// 4) 重试退避等待可被 ctx 取消中断

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

// TestAliasPrecedence: 别名与主参数来源层级不同时, 仅高优先级来源胜出
func TestAliasPrecedence(t *testing.T) {
	setup := func(t *testing.T, yaml string) (*pflag.FlagSet, *Options) {
		t.Helper()
		viper.Reset()
		t.Cleanup(viper.Reset)
		viper.SetEnvPrefix("GORIA")
		viper.SetEnvKeyReplacer(strings.NewReplacer("-", "_"))
		viper.AutomaticEnv()
		viper.SetConfigType("yaml")
		if err := viper.ReadConfig(strings.NewReader(yaml)); err != nil {
			t.Fatal(err)
		}
		fs := pflag.NewFlagSet("t", pflag.ContinueOnError)
		fs.StringP("dir", "d", ".", "")
		fs.String("output-dir", "", "")
		fs.StringP("user-agent", "U", "goria/1.0", "")
		fs.StringP("agent", "A", "", "")
		fs.String("limit-rate", "", "")
		fs.String("max-speed", "", "")
		if err := viper.BindPFlags(fs); err != nil {
			t.Fatal(err)
		}
		return fs, &Options{}
	}
	run := func(t *testing.T, fs *pflag.FlagSet, opt *Options) {
		t.Helper()
		if err := viper.Unmarshal(opt); err != nil {
			t.Fatal(err)
		}
		applyCurlAliases(opt, fs.Changed)
	}

	t.Run("配置文件别名不覆盖命令行主参数", func(t *testing.T) {
		fs, opt := setup(t, "output-dir: /cfg-dir\nagent: cfg-agent\n")
		if err := fs.Parse([]string{"-d", "/cli-dir"}); err != nil {
			t.Fatal(err)
		}
		run(t, fs, opt)
		if opt.Dir != "/cli-dir" {
			t.Fatalf("命令行 -d 被配置 output-dir 覆盖: %q", opt.Dir)
		}
		if opt.UserAgent != "cfg-agent" {
			t.Fatalf("主参数未显式时别名应生效: %q", opt.UserAgent)
		}
	})

	t.Run("环境变量别名优先于配置文件主参数", func(t *testing.T) {
		fs, opt := setup(t, "user-agent: cfg-ua\n")
		t.Setenv("GORIA_AGENT", "env-agent")
		if err := fs.Parse(nil); err != nil {
			t.Fatal(err)
		}
		run(t, fs, opt)
		if opt.UserAgent != "env-agent" {
			t.Fatalf("环境变量别名应覆盖配置文件主参数: %q", opt.UserAgent)
		}
	})

	t.Run("配置文件别名不覆盖环境变量主参数", func(t *testing.T) {
		fs, opt := setup(t, "output-dir: /cfg-dir\n")
		t.Setenv("GORIA_DIR", "/env-dir")
		if err := fs.Parse(nil); err != nil {
			t.Fatal(err)
		}
		run(t, fs, opt)
		if opt.Dir != "/env-dir" {
			t.Fatalf("环境变量主参数被配置别名覆盖: %q", opt.Dir)
		}
	})

	t.Run("命令行同时给出时主参数优先", func(t *testing.T) {
		fs, opt := setup(t, "")
		if err := fs.Parse([]string{"-d", "/cli-dir", "--output-dir", "/cli-alias"}); err != nil {
			t.Fatal(err)
		}
		run(t, fs, opt)
		if opt.Dir != "/cli-dir" {
			t.Fatalf("同层应主参数优先: %q", opt.Dir)
		}
	})
}

// TestRunDedupAndOutputConflict: 重复地址去重; 不同来源同名输出只允许一个任务写
func TestRunDedupAndOutputConflict(t *testing.T) {
	content := []byte("dup-content")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "file.bin", time.Now(), bytes.NewReader(content))
	}))
	defer srv.Close()

	// 同一 URL 重复 (即使带 -o): 去重后是单任务, 应成功
	dir := t.TempDir()
	opt := &Options{Dir: dir, Quiet: true, Out: "x.bin"}
	if err := run(opt, []string{srv.URL + "/a.bin", srv.URL + "/a.bin"}); err != nil {
		t.Fatalf("重复 URL 去重后应成功: %v", err)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "x.bin")); string(b) != string(content) {
		t.Fatalf("去重下载内容错误: %q", b)
	}

	// 两个不同 URL 落到同一输出名: 一个成功, 另一个报占用错误, 文件保持完整
	dir2 := t.TempDir()
	opt2 := &Options{Dir: dir2, Quiet: true, Split: 1}
	jobs := []job{
		{src: srv.URL + "/one/dup.bin", opt: opt2},
		{src: srv.URL + "/two/dup.bin", opt: opt2},
	}
	if err := runJobs(opt2, jobs); err == nil {
		t.Fatal("同名输出冲突应报错")
	}
	b, err := os.ReadFile(filepath.Join(dir2, "dup.bin"))
	if err != nil || string(b) != string(content) {
		t.Fatalf("冲突后输出文件应完整: %q %v", b, err)
	}
}

// TestMaxConnectionsGlobal: --max-connections 限制所有任务合计的并发请求数
func TestMaxConnectionsGlobal(t *testing.T) {
	content := bytes.Repeat([]byte("x"), 64*1024)
	var mu sync.Mutex
	cur, peak := 0, 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		cur++
		if cur > peak {
			peak = cur
		}
		mu.Unlock()
		time.Sleep(40 * time.Millisecond)
		mu.Lock()
		cur--
		mu.Unlock()
		http.ServeContent(w, r, "file.bin", time.Now(), bytes.NewReader(content))
	}))
	defer srv.Close()

	dir := t.TempDir()
	opt := &Options{Dir: dir, Quiet: true, Split: 4, MaxConns: 2, Retries: 0}
	if err := runJobs(opt, []job{{src: srv.URL + "/file.bin", opt: opt}}); err != nil {
		t.Fatalf("下载失败: %v", err)
	}
	mu.Lock()
	p := peak
	mu.Unlock()
	if p > 2 {
		t.Fatalf("并发连接峰值 %d 超过 --max-connections 2", p)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "file.bin")); !bytes.Equal(b, content) {
		t.Fatalf("内容错误: %d 字节", len(b))
	}
}

// TestRetryWaitCancelable: 长退避等待期间取消 ctx, 应尽快返回而不是等完 retry-delay
func TestRetryWaitCancelable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") == "bytes=0-0" {
			w.Header().Set("Content-Range", "bytes 0-0/10")
			w.WriteHeader(http.StatusPartialContent)
			w.Write([]byte("x"))
			return
		}
		http.Error(w, "boom", 500)
	}))
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(150*time.Millisecond, cancel)
	opt := &Options{Dir: t.TempDir(), Split: 1, Retries: 3, RetryDelay: 10}
	start := time.Now()
	if err := DownloadHTTP(ctx, srv.URL+"/f.bin", opt, dlTask(NewUI(true)), NewUI(true)); err == nil {
		t.Fatal("应失败")
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("重试等待未响应取消, 耗时 %v", d)
	}
}
