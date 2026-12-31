package main

// 原始 TCP 请求 (turl 风格): 绕过 net/http 直接连接 host:port 收发字节,
// 用于调试手写/畸形 HTTP 报文、查看原始响应或访问非 HTTP 协议。
// 与下载引擎完全独立: 不分片、不写 .goria、不进会话、不显示进度条。

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"
)

// rawHTTPMethods 与 turl 一致, 仅用于 --http 的方法白名单校验 (--force 可绕过)
var rawHTTPMethods = []string{"GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS", "CONNECT", "TRACE"}

type rawConfig struct {
	Addr            string
	Content         string
	ContentSet      bool // 显式给了 --content (即使是空串)
	ContentFile     string
	HTTPMethod      string
	HideHTTPHeaders bool
	Output          string
	Timeout         float64 // 秒, 0 表示不设超时 (需 --force)
	Force           bool
	Debug           bool
}

func newRawCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "raw host:port",
		Short: "发送原始 TCP 请求 (turl 风格, 不经 HTTP 库解析)",
		Long: `直接连接 host:port 并发送原始字节, 把服务器响应原样写到标准输出 (或 -o 文件)。
默认把 --content / --content-file / 标准输入的内容原样作为报文发出;
加 --http METHOD 时自动拼装 HTTP/1.1 请求行、Host、Content-Length 等头部, 内容作为请求体。
该子命令不读取配置文件与 GORIA_* 环境变量。`,
		Example: `  goria raw 127.0.0.1:80 --content "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"
  goria raw 127.0.0.1:80 --http GET
  goria raw 127.0.0.1:8080/hello --http POST --content "a=1"
  goria raw example.com:80 --content-file ./req.txt --timeout 3
  goria raw 127.0.0.1:80 --http GET --hide-http-headers -o body.bin`,
		Args: func(_ *cobra.Command, args []string) error {
			if len(args) != 1 {
				return fmt.Errorf("请提供且仅提供一个目标地址, 如 127.0.0.1:80")
			}
			return nil
		},
		// raw 不依赖配置文件, 覆盖根命令的 PersistentPreRunE (避免 viper 初始化/绑定这些一次性参数)
		PersistentPreRunE: func(*cobra.Command, []string) error { return nil },
		RunE: func(cmd *cobra.Command, args []string) error {
			f := cmd.Flags()
			cfg := rawConfig{Addr: args[0]}
			cfg.Content, _ = f.GetString("content")
			cfg.ContentSet = f.Changed("content")
			cfg.ContentFile, _ = f.GetString("content-file")
			cfg.HTTPMethod, _ = f.GetString("http")
			cfg.HideHTTPHeaders, _ = f.GetBool("hide-http-headers")
			cfg.Output, _ = f.GetString("output")
			cfg.Timeout, _ = f.GetFloat64("timeout")
			cfg.Force, _ = f.GetBool("force")
			cfg.Debug, _ = f.GetBool("debug")
			ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer cancel()
			return executeRaw(ctx, cfg, os.Stdin, os.Stdout, os.Stderr)
		},
	}

	f := cmd.Flags()
	f.StringP("content", "c", "", "请求内容 (支持 \\r \\n \\t \\\\ \\\" \\' 转义; 覆盖 --content-file)")
	f.String("content-file", "", "从文件读取请求内容 (按原始字节发送, 不做转义)")
	f.String("http", "", "HTTP 方法: 自动拼装请求行/Host/Content-Length, 内容作为请求体")
	f.Bool("hide-http-headers", false, "只输出 HTTP 响应体, 不输出响应头")
	f.StringP("output", "o", "", "把响应写入文件 (默认写到标准输出)")
	f.Float64P("timeout", "t", 5, "连接/读取超时 (秒, 支持小数; 0 需配合 --force)")
	f.BoolP("force", "f", false, "允许自定义 HTTP 方法/关闭超时, 并覆盖已存在的输出文件")
	f.Bool("debug", false, "把解析结果与请求内容打印到标准错误")
	return cmd
}

// parseRawAddr 解析目标地址: 支持可选的 scheme 前缀、host:port、IPv6 [::1]:port,
// 以及可选的路径/查询串 (如 http://127.0.0.1:8080/a?b=1)。scheme 本身不参与建连 (裸 TCP)。
func parseRawAddr(addr string) (authority, path string, err error) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return "", "", fmt.Errorf("目标地址为空, 需要 host:port")
	}
	if i := strings.Index(addr, "://"); i >= 0 {
		scheme := addr[:i]
		if scheme == "" || strings.ContainsAny(scheme, " \t\r\n") {
			return "", "", fmt.Errorf("目标地址 %q 的协议前缀无效", addr)
		}
		addr = addr[i+3:]
	}
	// 在第一个 / 或 ? 处切分主机与路径, 查询串无前导 / 时补上 /
	cut := len(addr)
	for i := 0; i < len(addr); i++ {
		if addr[i] == '/' || addr[i] == '?' {
			cut = i
			break
		}
	}
	authority, rest := addr[:cut], addr[cut:]
	if authority == "" {
		return "", "", fmt.Errorf("目标地址 %q 缺少 host:port", addr)
	}
	host, port, serr := net.SplitHostPort(authority)
	if serr != nil {
		return "", "", fmt.Errorf("目标地址 %q 无效, 需要 host:port (IPv6 用 [::1]:port): %v", authority, serr)
	}
	if host == "" {
		return "", "", fmt.Errorf("目标地址 %q 缺少主机名", authority)
	}
	n, perr := strconv.Atoi(port)
	if perr != nil || n < 1 || n > 65535 {
		return "", "", fmt.Errorf("目标地址 %q 的端口无效 (需为 1-65535)", authority)
	}
	switch {
	case rest == "":
		path = "/"
	case rest[0] == '?':
		path = "/" + rest
	default:
		path = rest
	}
	return authority, path, nil
}

// normalizeRawContent 单遍解码 turl 风格的转义序列: \r \n \t \\ \" \'
// 未知转义 (如 \x) 原样保留, 与 turl 行为一致; 单遍处理避免 "\\n" 被误解成换行
func normalizeRawContent(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] != '\\' || i+1 >= len(s) {
			b.WriteByte(s[i])
			continue
		}
		switch s[i+1] {
		case 'r':
			b.WriteByte('\r')
			i++
		case 'n':
			b.WriteByte('\n')
			i++
		case 't':
			b.WriteByte('\t')
			i++
		case '\\':
			b.WriteByte('\\')
			i++
		case '"':
			b.WriteByte('"')
			i++
		case '\'':
			b.WriteByte('\'')
			i++
		default:
			b.WriteByte('\\') // 保留未知转义的反斜杠
		}
	}
	return b.String()
}

func validRawHTTPMethod(method string) bool {
	for _, m := range rawHTTPMethods {
		if method == m {
			return true
		}
	}
	return false
}

// buildRawHTTPRequest 按 turl 的 HTTP 模式拼装请求: 请求行 + Host/UA/Accept/Connection/Content-Length 头 + 请求体
func buildRawHTTPRequest(method, path, authority string, body []byte) []byte {
	var b bytes.Buffer
	b.Grow(len(body) + len(path) + len(authority) + 128)
	fmt.Fprintf(&b, "%s %s HTTP/1.1\r\n", method, path)
	fmt.Fprintf(&b, "Host: %s\r\n", authority)
	fmt.Fprintf(&b, "User-Agent: goria/%s\r\n", version)
	b.WriteString("Accept: */*\r\n")
	b.WriteString("Connection: close\r\n")
	fmt.Fprintf(&b, "Content-Length: %d\r\n\r\n", len(body))
	b.Write(body)
	return b.Bytes()
}

// stripHTTPResponseHeaders 去掉响应头, 返回响应体; 兼容 \r\n\r\n 与 \n\n 分隔
func stripHTTPResponseHeaders(resp []byte) ([]byte, error) {
	if i := bytes.Index(resp, []byte("\r\n\r\n")); i >= 0 {
		return resp[i+4:], nil
	}
	if i := bytes.Index(resp, []byte("\n\n")); i >= 0 {
		return resp[i+2:], nil
	}
	return nil, fmt.Errorf("无法解析 HTTP 响应头 (未找到头部结束标记), 可用 --debug 查看原始响应")
}

// executeRaw 是 raw 子命令的可测试实现: 参数校验 -> 读取请求内容 -> 建连收发 -> 输出
func executeRaw(ctx context.Context, cfg rawConfig, stdin io.Reader, stdout, stderr io.Writer) error {
	if cfg.Timeout < 0 {
		return fmt.Errorf("--timeout 不能为负")
	}
	if cfg.Timeout == 0 && !cfg.Force {
		return fmt.Errorf("--timeout 为 0 会无限等待; 如确需关闭超时请加 --force")
	}
	authority, path, err := parseRawAddr(cfg.Addr)
	if err != nil {
		return err
	}

	method := strings.ToUpper(strings.TrimSpace(cfg.HTTPMethod))
	if method != "" && !cfg.Force && !validRawHTTPMethod(method) {
		return fmt.Errorf("无效的 HTTP 方法 %q (可用: %s; 或用 --force 自定义)",
			cfg.HTTPMethod, strings.Join(rawHTTPMethods, "/"))
	}

	var body []byte
	switch {
	case cfg.ContentSet:
		body = []byte(normalizeRawContent(cfg.Content))
	case cfg.ContentFile != "":
		b, rerr := os.ReadFile(cfg.ContentFile)
		if rerr != nil {
			return fmt.Errorf("读取请求内容文件 %s 失败: %w", cfg.ContentFile, rerr)
		}
		body = b
	default:
		// 未提供内容: 非终端输入 (管道/重定向) 读全部; 终端输入不阻塞, HTTP 模式按空请求体处理
		isTerminal := false
		if f, ok := stdin.(*os.File); ok {
			if fi, ferr := f.Stat(); ferr == nil && fi.Mode()&os.ModeCharDevice != 0 {
				isTerminal = true
			}
		}
		if isTerminal {
			if method == "" {
				return fmt.Errorf("请用 --content / --content-file 提供原始请求内容, 或通过管道/重定向输入")
			}
			// HTTP 模式未给内容且终端输入: 空请求体
		} else if b, rerr := io.ReadAll(stdin); rerr != nil {
			return fmt.Errorf("读取标准输入失败: %w", rerr)
		} else {
			body = b
		}
	}

	var payload []byte
	if method != "" {
		payload = buildRawHTTPRequest(method, path, authority, body)
	} else {
		payload = body
	}

	if cfg.Debug {
		fmt.Fprintf(stderr, "--- TARGET ---\naddress: %s\npath: %s\n--- REQUEST (%d 字节) ---\n", authority, path, len(payload))
		stderr.Write(payload)
		if len(payload) > 0 && payload[len(payload)-1] != '\n' {
			fmt.Fprintln(stderr)
		}
	}

	resp, err := rawRoundTrip(ctx, authority, payload, cfg.Timeout, stderr)
	if err != nil {
		return err
	}
	if cfg.HideHTTPHeaders {
		resp, err = stripHTTPResponseHeaders(resp)
		if err != nil {
			return err
		}
	}

	if cfg.Output != "" {
		if _, serr := os.Stat(cfg.Output); serr == nil && !cfg.Force {
			return fmt.Errorf("输出文件 %s 已存在, 使用 --force 覆盖", cfg.Output)
		}
		if werr := os.WriteFile(cfg.Output, resp, 0o644); werr != nil {
			return fmt.Errorf("写入输出文件 %s 失败: %w", cfg.Output, werr)
		}
		return nil
	}
	if len(resp) > 0 {
		if _, werr := stdout.Write(resp); werr != nil {
			return fmt.Errorf("输出响应失败: %w", werr)
		}
	}
	return nil
}

// rawRoundTrip 直连目标发送 payload 并读回全部响应字节。
// timeout > 0 时: 连接超时 + 每次写入/读取的空闲超时; 读取超时但已有部分数据时保留已读部分并警告。
func rawRoundTrip(ctx context.Context, authority string, payload []byte, timeoutSec float64, stderr io.Writer) ([]byte, error) {
	var timeout time.Duration
	if timeoutSec > 0 {
		timeout = time.Duration(timeoutSec * float64(time.Second))
	}
	dialer := net.Dialer{}
	if timeout > 0 {
		dialer.Timeout = timeout
	}
	conn, err := dialer.DialContext(ctx, "tcp", authority)
	if err != nil {
		return nil, fmt.Errorf("连接 %s 失败: %w", authority, err)
	}
	defer conn.Close()

	// ctx 取消 (Ctrl+C) 时关闭连接, 唤醒阻塞中的读写
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			conn.Close()
		case <-done:
		}
	}()

	if timeout > 0 {
		_ = conn.SetWriteDeadline(time.Now().Add(timeout))
	}
	if _, err := conn.Write(payload); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("发送请求失败: %w", err)
	}

	var out bytes.Buffer
	buf := make([]byte, 32*1024)
	for {
		if timeout > 0 {
			_ = conn.SetReadDeadline(time.Now().Add(timeout))
		}
		n, rerr := conn.Read(buf)
		if n > 0 {
			out.Write(buf[:n])
		}
		if rerr == nil {
			continue
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		var ne net.Error
		if errors.As(rerr, &ne) && ne.Timeout() {
			if out.Len() > 0 {
				fmt.Fprintf(stderr, "警告: 读取响应超时 (%s), 只保留已收到的 %d 字节\n", timeout, out.Len())
				break
			}
			return nil, fmt.Errorf("读取响应超时 (%s)", timeout)
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("读取响应失败: %w", rerr)
	}
	return out.Bytes(), nil
}
