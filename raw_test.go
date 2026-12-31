package main

// raw 子命令测试: 地址解析、转义解码、HTTP 模式拼装、裸 TCP 收发、
// 响应头剥离、超时/部分响应、输入来源 (content/content-file/stdin)、输出文件与参数校验。

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// startRawTestServer 在本地启一个只接受一次连接的 TCP 服务器, 返回地址
func startRawTestServer(t *testing.T, handler func(conn net.Conn)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		handler(conn)
	}()
	return ln.Addr().String()
}

// readTestHTTPRequest 从连接上按头部 Content-Length 读出一条完整 HTTP 请求
func readTestHTTPRequest(conn net.Conn) []byte {
	br := bufio.NewReader(conn)
	var out bytes.Buffer
	clen := 0
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return out.Bytes()
		}
		out.WriteString(line)
		low := strings.ToLower(strings.TrimSpace(line))
		if strings.HasPrefix(low, "content-length:") {
			clen, _ = strconv.Atoi(strings.TrimSpace(low[len("content-length:"):]))
		}
		if line == "\r\n" || line == "\n" {
			break
		}
	}
	if clen > 0 {
		body := make([]byte, clen)
		if _, err := io.ReadFull(br, body); err == nil {
			out.Write(body)
		}
	}
	return out.Bytes()
}

func TestParseRawAddr(t *testing.T) {
	valid := []struct {
		in, authority, path string
	}{
		{"127.0.0.1:80", "127.0.0.1:80", "/"},
		{"http://127.0.0.1:8080/a/b?x=1", "127.0.0.1:8080", "/a/b?x=1"},
		{"127.0.0.1:80?x=1", "127.0.0.1:80", "/?x=1"},
		{"[::1]:8080/x", "[::1]:8080", "/x"},
		{"  example.com:443  ", "example.com:443", "/"},
		{"http://example.com:80/path/", "example.com:80", "/path/"},
	}
	for _, tc := range valid {
		a, p, err := parseRawAddr(tc.in)
		if err != nil {
			t.Errorf("parseRawAddr(%q) 报错: %v", tc.in, err)
			continue
		}
		if a != tc.authority || p != tc.path {
			t.Errorf("parseRawAddr(%q) = (%q, %q), 期望 (%q, %q)", tc.in, a, p, tc.authority, tc.path)
		}
	}
	invalid := []string{"", "127.0.0.1", "127.0.0.1:0", "127.0.0.1:99999", ":80", "http://:80", "://x:80", "127.0.0.1:abc"}
	for _, in := range invalid {
		if _, _, err := parseRawAddr(in); err == nil {
			t.Errorf("parseRawAddr(%q) 应报错", in)
		}
	}
}

func TestNormalizeRawContent(t *testing.T) {
	cases := []struct{ in, want string }{
		{`GET / HTTP/1.1\r\nHost: a\r\n\r\n`, "GET / HTTP/1.1\r\nHost: a\r\n\r\n"},
		{`a\\nb`, `a\nb`}, // \\ 先成反斜杠, 后面的 n 不再当转义
		{`\t\"\'`, "\t\"'"},
		{`\x41`, `\x41`}, // 未知转义原样保留
		{`tail\`, `tail\`},
		{`plain`, "plain"},
	}
	for _, tc := range cases {
		if got := normalizeRawContent(tc.in); got != tc.want {
			t.Errorf("normalizeRawContent(%q) = %q, 期望 %q", tc.in, got, tc.want)
		}
	}
}

func TestRawHTTPMode(t *testing.T) {
	gotReq := make(chan []byte, 1)
	resp := "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nX-Test: 1\r\n\r\nhello"
	addr := startRawTestServer(t, func(conn net.Conn) {
		req := readTestHTTPRequest(conn)
		gotReq <- req
		_, _ = conn.Write([]byte(resp))
	})

	var out, errBuf bytes.Buffer
	cfg := rawConfig{
		Addr:       "http://" + addr + "/hello?x=1",
		Content:    "a=1",
		ContentSet: true,
		HTTPMethod: "post", // 小写也应归一化为 POST
		Timeout:    3,
	}
	if err := executeRaw(context.Background(), cfg, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("executeRaw 失败: %v", err)
	}
	req := <-gotReq
	if !strings.HasPrefix(string(req), "POST /hello?x=1 HTTP/1.1\r\n") {
		t.Fatalf("请求行错误: %q", string(req))
	}
	wantParts := []string{
		"Host: " + addr + "\r\n",
		"User-Agent: goria/" + version + "\r\n",
		"Accept: */*\r\n",
		"Connection: close\r\n",
		"Content-Length: 3\r\n\r\n",
	}
	for _, p := range wantParts {
		if !strings.Contains(string(req), p) {
			t.Errorf("请求缺少 %q: %q", p, string(req))
		}
	}
	if !strings.HasSuffix(string(req), "\r\n\r\na=1") {
		t.Errorf("请求体错误: %q", string(req))
	}
	if out.String() != resp {
		t.Errorf("默认应原样输出完整响应, 实得 %q", out.String())
	}
}

func TestRawPlainModeBinaryAndOutput(t *testing.T) {
	rawResp := []byte{0x00, 0xff, 0xfe, 'O', 'K', '\r', '\n'}
	gotReq := make(chan []byte, 1)
	addr := startRawTestServer(t, func(conn net.Conn) {
		buf := make([]byte, 6)
		n, _ := io.ReadFull(conn, buf)
		gotReq <- buf[:n]
		_, _ = conn.Write(rawResp)
	})
	cfg := rawConfig{Addr: addr, Content: `PING\r\n`, ContentSet: true, Timeout: 2}
	var out, errBuf bytes.Buffer
	if err := executeRaw(context.Background(), cfg, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("executeRaw 失败: %v", err)
	}
	if req := <-gotReq; string(req) != "PING\r\n" {
		t.Errorf("原始模式应发送转义后的内容, 实得 %q", string(req))
	}
	if !bytes.Equal(out.Bytes(), rawResp) {
		t.Errorf("二进制响应未原样输出: %v", out.Bytes())
	}

	// -o 输出文件: 内容同样是原始字节
	addr2 := startRawTestServer(t, func(conn net.Conn) {
		buf := make([]byte, 4)
		_, _ = io.ReadFull(conn, buf)
		_, _ = conn.Write(rawResp)
	})
	outFile := filepath.Join(t.TempDir(), "resp.bin")
	cfg2 := rawConfig{Addr: addr2, Content: "PING", ContentSet: true, Output: outFile, Timeout: 2}
	var out2, err2 bytes.Buffer
	if err := executeRaw(context.Background(), cfg2, strings.NewReader(""), &out2, &err2); err != nil {
		t.Fatalf("写入输出文件失败: %v", err)
	}
	if out2.Len() != 0 {
		t.Errorf("指定 -o 时不应再写 stdout: %q", out2.String())
	}
	if b, err := os.ReadFile(outFile); err != nil || !bytes.Equal(b, rawResp) {
		t.Fatalf("输出文件内容错误: %v %v", b, err)
	}
}

func TestRawHideHeaders(t *testing.T) {
	body := []byte("BODY\x00BIN")
	resp := append([]byte("HTTP/1.1 200 OK\r\nContent-Type: x\r\n\r\n"), body...)
	addr := startRawTestServer(t, func(conn net.Conn) {
		_ = readTestHTTPRequest(conn)
		_, _ = conn.Write(resp)
	})
	cfg := rawConfig{Addr: addr, HTTPMethod: "GET", HideHTTPHeaders: true, Timeout: 2}
	var out, errBuf bytes.Buffer
	if err := executeRaw(context.Background(), cfg, bytes.NewReader(nil), &out, &errBuf); err != nil {
		t.Fatalf("executeRaw 失败: %v", err)
	}
	if !bytes.Equal(out.Bytes(), body) {
		t.Errorf("剥离响应头后内容错误: %q", out.Bytes())
	}

	// 非 HTTP 响应: 应报错
	addr2 := startRawTestServer(t, func(conn net.Conn) {
		buf := make([]byte, 8)
		_, _ = io.ReadFull(conn, buf)
		_, _ = conn.Write([]byte("NOT-HTTP"))
	})
	cfg2 := rawConfig{Addr: addr2, Content: "12345678", ContentSet: true, HideHTTPHeaders: true, Timeout: 2}
	if err := executeRaw(context.Background(), cfg2, strings.NewReader(""), io.Discard, &errBuf); err == nil || !strings.Contains(err.Error(), "响应头") {
		t.Fatalf("非 HTTP 响应应报解析错误, 实得: %v", err)
	}
}

func TestRawTimeout(t *testing.T) {
	// 完全无响应: 超时报错
	addr := startRawTestServer(t, func(conn net.Conn) {
		buf := make([]byte, 4)
		_, _ = io.ReadFull(conn, buf)
		time.Sleep(2 * time.Second)
	})
	cfg := rawConfig{Addr: addr, Content: "PING", ContentSet: true, Timeout: 0.15}
	start := time.Now()
	err := executeRaw(context.Background(), cfg, strings.NewReader(""), io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "超时") {
		t.Fatalf("应报读取超时, 实得: %v", err)
	}
	if d := time.Since(start); d > 1500*time.Millisecond {
		t.Fatalf("超时参数未生效, 耗时 %v", d)
	}

	// 已收到部分数据后超时: 保留部分响应并警告
	addr2 := startRawTestServer(t, func(conn net.Conn) {
		buf := make([]byte, 4)
		_, _ = io.ReadFull(conn, buf)
		_, _ = conn.Write([]byte("PARTIAL"))
		time.Sleep(2 * time.Second)
	})
	cfg2 := rawConfig{Addr: addr2, Content: "PING", ContentSet: true, Timeout: 0.15}
	var out, errBuf bytes.Buffer
	if err := executeRaw(context.Background(), cfg2, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("部分响应不应报错: %v", err)
	}
	if out.String() != "PARTIAL" {
		t.Fatalf("应保留部分响应, 实得 %q", out.String())
	}
	if !strings.Contains(errBuf.String(), "超时") {
		t.Errorf("应输出超时警告, 实得 %q", errBuf.String())
	}
}

func TestRawContentSources(t *testing.T) {
	// content-file 按原始字节发送, 不做转义
	fileBytes := []byte(`A\nB`) // 4 字节: A \ n B
	f := filepath.Join(t.TempDir(), "req.txt")
	if err := os.WriteFile(f, fileBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	got := make(chan []byte, 1)
	addr := startRawTestServer(t, func(conn net.Conn) {
		buf := make([]byte, len(fileBytes))
		_, _ = io.ReadFull(conn, buf)
		got <- buf
		_, _ = conn.Write([]byte("OK"))
	})
	cfg := rawConfig{Addr: addr, ContentFile: f, Timeout: 2}
	if err := executeRaw(context.Background(), cfg, strings.NewReader("ignored"), io.Discard, io.Discard); err != nil {
		t.Fatalf("content-file 失败: %v", err)
	}
	if b := <-got; !bytes.Equal(b, fileBytes) {
		t.Fatalf("content-file 应原样发送: %q", b)
	}

	// --content 覆盖 --content-file
	got2 := make(chan []byte, 1)
	addr2 := startRawTestServer(t, func(conn net.Conn) {
		buf := make([]byte, 4)
		_, _ = io.ReadFull(conn, buf)
		got2 <- buf
		_, _ = conn.Write([]byte("OK"))
	})
	cfg2 := rawConfig{Addr: addr2, Content: "WIN!", ContentSet: true, ContentFile: f, Timeout: 2}
	if err := executeRaw(context.Background(), cfg2, strings.NewReader(""), io.Discard, io.Discard); err != nil {
		t.Fatalf("content 覆盖失败: %v", err)
	}
	if b := <-got2; string(b) != "WIN!" {
		t.Fatalf("--content 应覆盖 --content-file: %q", b)
	}

	// 无内容参数时从 stdin 读取
	got3 := make(chan []byte, 1)
	addr3 := startRawTestServer(t, func(conn net.Conn) {
		buf := make([]byte, 9)
		_, _ = io.ReadFull(conn, buf)
		got3 <- buf
		_, _ = conn.Write([]byte("OK"))
	})
	cfg3 := rawConfig{Addr: addr3, Timeout: 2}
	if err := executeRaw(context.Background(), cfg3, strings.NewReader("FROMSTDIN"), io.Discard, io.Discard); err != nil {
		t.Fatalf("stdin 模式失败: %v", err)
	}
	if b := <-got3; string(b) != "FROMSTDIN" {
		t.Fatalf("应发送 stdin 内容: %q", b)
	}
}

func TestRawOutputFileConflicts(t *testing.T) {
	addr := startRawTestServer(t, func(conn net.Conn) {
		buf := make([]byte, 4)
		_, _ = io.ReadFull(conn, buf)
		_, _ = conn.Write([]byte("NEW"))
	})
	outFile := filepath.Join(t.TempDir(), "out.bin")
	if err := os.WriteFile(outFile, []byte("OLD"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := rawConfig{Addr: addr, Content: "PING", ContentSet: true, Output: outFile, Timeout: 2}
	err := executeRaw(context.Background(), cfg, strings.NewReader(""), io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "已存在") {
		t.Fatalf("已存在输出文件应报错, 实得: %v", err)
	}
	if b, _ := os.ReadFile(outFile); string(b) != "OLD" {
		t.Fatalf("冲突时不应改写文件: %q", b)
	}

	addr2 := startRawTestServer(t, func(conn net.Conn) {
		buf := make([]byte, 4)
		_, _ = io.ReadFull(conn, buf)
		_, _ = conn.Write([]byte("NEW"))
	})
	cfg2 := rawConfig{Addr: addr2, Content: "PING", ContentSet: true, Output: outFile, Timeout: 2, Force: true}
	if err := executeRaw(context.Background(), cfg2, strings.NewReader(""), io.Discard, io.Discard); err != nil {
		t.Fatalf("--force 应允许覆盖: %v", err)
	}
	if b, _ := os.ReadFile(outFile); string(b) != "NEW" {
		t.Fatalf("覆盖后内容错误: %q", b)
	}
}

func TestRawValidationAndCommandWiring(t *testing.T) {
	// 无效 HTTP 方法
	cfg := rawConfig{Addr: "127.0.0.1:1", HTTPMethod: "BOGUS", Timeout: 1}
	err := executeRaw(context.Background(), cfg, strings.NewReader(""), io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "无效的 HTTP 方法") {
		t.Fatalf("应拒绝无效方法, 实得: %v", err)
	}
	// timeout=0 需要 --force
	cfg = rawConfig{Addr: "127.0.0.1:1", Timeout: 0}
	if err := executeRaw(context.Background(), cfg, strings.NewReader(""), io.Discard, io.Discard); err == nil || !strings.Contains(err.Error(), "--force") {
		t.Fatalf("timeout=0 应要求 --force, 实得: %v", err)
	}
	// --force 允许自定义方法
	gotMethodReq := make(chan []byte, 1)
	addr := startRawTestServer(t, func(conn net.Conn) {
		req := readTestHTTPRequest(conn)
		gotMethodReq <- req
		_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\n\r\nok"))
	})
	cfg = rawConfig{Addr: addr, HTTPMethod: "BOGUS", Force: true, Timeout: 2}
	if err := executeRaw(context.Background(), cfg, bytes.NewReader(nil), io.Discard, io.Discard); err != nil {
		t.Fatalf("--force 自定义方法应可用: %v", err)
	}
	if req := <-gotMethodReq; !strings.HasPrefix(string(req), "BOGUS / HTTP/1.1\r\n") {
		t.Fatalf("自定义方法请求行错误: %q", req)
	}

	// 命令与参数接线
	cmd := newRawCommand()
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	for _, name := range []string{"content", "content-file", "http", "hide-http-headers", "output", "timeout", "force", "debug"} {
		if cmd.Flags().Lookup(name) == nil {
			t.Errorf("raw 命令缺少 --%s", name)
		}
	}
	if v, _ := cmd.Flags().GetFloat64("timeout"); v != 5 {
		t.Errorf("--timeout 默认值应为 5, 实得 %v", v)
	}
	// 参数个数校验
	cmd.SetArgs([]string{})
	if err := cmd.Execute(); err == nil || !strings.Contains(err.Error(), "目标地址") {
		t.Fatalf("缺地址应报错, 实得: %v", err)
	}
	// 通过命令传入无效方法, 应在联网前失败
	cmd2 := newRawCommand()
	cmd2.SilenceUsage = true
	cmd2.SilenceErrors = true
	cmd2.SetArgs([]string{"127.0.0.1:1", "--http", "NOPE", "--timeout", "1"})
	if err := cmd2.Execute(); err == nil || !strings.Contains(err.Error(), "无效的 HTTP 方法") {
		t.Fatalf("命令行无效方法应报错, 实得: %v", err)
	}
}

func TestRawConnectionRefused(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	cfg := rawConfig{Addr: addr, Content: "PING", ContentSet: true, Timeout: 1}
	if err := executeRaw(context.Background(), cfg, strings.NewReader(""), io.Discard, io.Discard); err == nil || !strings.Contains(err.Error(), "连接") {
		t.Fatalf("连接关闭端口应报错, 实得: %v", err)
	}
}
