# goria — 类 aria2 下载工具 (Go)

库: cobra + pflag (CLI) / viper (配置 + 环境变量) / vbauerster/mpb (多任务进度条) / pterm (日志、汇总表) / anacrolix/torrent (BT) / x/time/rate (限速)

功能: HTTP/HTTPS 多连接分段下载、断点续传 (.goria 控制文件)、并发任务、全局限速、全局并发连接上限 (--max-connections)、代理、自定义 Header、失败重试、sha256/sha1/md5 校验、BT 种子与磁力链接 (含选择性下载 --select-files)、做种、会话持久化 (goria resume)、运行结果 JSON 报告 (--write-log)、curl 兼容参数与原始 TCP 请求 (goria raw, 见下文)。

协议: HTTP/HTTPS (含 HTTP/2、HTTP/3)、FTP/FTPS、SFTP、BitTorrent/磁力链接、HLS (m3u8)、Metalink (.metalink/.meta4)。FTP/SFTP 同样支持分片下载与 .goria 断点续传、限速与校验:

- FTP: `goria ftp://user:pass@host/path/file` (凭据也可 `-u user:pass`, 缺省匿名; 被动模式, 每段一连接走 REST; `ftps://` 为显式 TLS; 服务器不支持 SIZE 时回落单连接; --proxy 不适用于 FTP)
- SFTP: `goria sftp://user@host/path/file` (密码/私钥/SSH agent 认证, `--sftp-private-key` 指定私钥, 缺省尝试 `~/.ssh/id_ed25519` 等与 agent; 有 known_hosts 时严格校验主机密钥; 代理仅支持 socks5)。两者均只下单文件, 不递归目录; `--range/--continue-at` 与 curl 请求参数不适用于 FTP/SFTP
- HLS: `goria https://example.com/index.m3u8` 自动解析播放列表并发拉分片 (`-x` 控制并发), 按序拼成单个 `.ts`。支持主列表选最高码率、AES-128 解密 (显式 IV/序列号 IV)、EXT-X-BYTERANGE、EXT-X-MAP; 分片清单落在 `<输出>.hls.json`, 中断后重跑可续; 直播流 (无 EXT-X-ENDLIST) 不支持
- Metalink: `goria file.meta4` 或 `goria file.metalink` (本地文件或 http(s) 地址)。多镜像同下: 探测逐个试、每段在一轮内轮换镜像故障转移; `<pieces>` 分片哈希逐片校验, 坏片自动从其它镜像定点重取修复, 最后整文件哈希校验

```
goria -x 16 https://example.com/big.iso
goria -d ./dl -j 3 -i urls.txt
goria --max-connections 32 -x 16 -j 8 -i urls.txt   # 所有任务合计最多 32 条连接
goria --max-speed 2M -o a.zip https://example.com/a.zip
goria --checksum sha256=... https://example.com/a.iso
goria "magnet:?xt=urn:btih:..."
goria ./ubuntu.torrent --seed-ratio 1.0
goria ./pack.torrent --select-files 0,3-5        # BT 只下载指定序号的文件 (从 0 开始, 3-5 为闭区间)
goria --write-log ./result.json -i urls.txt      # 把每个任务的状态/字节数/错误写入 JSON
goria --save-session ./session.json -i urls.txt   # 保存未完成任务到会话文件
goria resume                                       # 恢复未完成任务
goria config            # 查看生效配置
```

## curl 兼容参数

常用 curl 参数名可以直接用 (含配置文件键与环境变量 `GORIA_*`)。与 aria2 命名冲突的短名保持原义、只提供长名: `-d` 仍是保存目录 (发送数据用 `--data`)、`-x` 仍是分片数 (代理用 `--proxy`)、`-m` 仍是重试次数 (超时用 `--max-time`)、`-i` 仍是任务列表 (响应头入文件用 `--include`)、`-k` 仍是最小分片 (`--insecure` 本就同名)。

第一档 (下载行为):

- 别名: `-A` = `--user-agent`、`--limit-rate` = `--max-speed`、`--proxy` = `--all-proxy`、`--output-dir` = `--dir`、`-Z/--parallel-max` = `-j`、`--retry` = `--max-tries`、`-O/-J` (goria 本就默认用远程/Content-Disposition 文件名)
- 请求头: `-e/--referer`、`-b/--cookie` (`a=b; c=d` 字面值, 或 Netscape 格式 cookie 文件)、`-c/--cookie-jar` 保存响应 Cookie、`-u/--user` Basic Auth
- TLS/网络: `--cacert`、`--cert/--key` (客户端证书)、`--compressed`、`-4/--ipv4`、`-6/--ipv6`
- 控制: `--connect-timeout`、`--max-time` (单任务总超时)、`--retry-delay`、`-L/--location` 与 `--no-location`、`--max-redirs`、`-f/--fail`、`-C/--continue-at` 按偏移续传、`-r/--range` 只下字节区间、`-z/--time-cond` 条件下载 (304 跳过)、`--create-dirs`

```
goria -A "Mozilla/5.0" -e https://ref.example/ -b "sid=42" https://example.com/a.zip
goria -r 0-1048575 https://example.com/big.iso        # 只下第一个 MiB
goria -z @last.zip https://example.com/last.zip       # 服务器未更新则跳过
goria -C 4096 https://example.com/big.iso             # 从已有文件的 4096 字节处续传
```

第二档 (单连接请求): 带请求体、非 GET 方法或 `--include` 的任务不分片、不写控制文件、不可断点续传, 其余 (限速、校验、cookie-jar、会话外) 照常。会话持久化不记录这类任务 (请求体可能含敏感数据)。

- `-X/--request` 方法; `--data` / `--data-binary` / `--data-raw` / `--data-urlencode` 发送数据 (`@文件` 语义与 curl 同, 多段以 `&` 连接, 有数据时默认 POST); `-F/--form` multipart (`name=value`、`name=@文件[;type=;filename=]`、`name=<文件`)
- `-I/--head` 只取响应头; `-D/--dump-header` 响应头写文件 (`-` 为 stderr); `--include` 响应头写入输出文件开头; `-v/--verbose` 打印请求/响应 (Authorization/Cookie 脱敏); `-s/--silent` 静默, `-S/--show-error` 静默时仍显示错误

协议选择 (仅 HTTPS; 明文 h2c 不支持):

- 默认自动协商: HTTPS 经 ALPN 协商 HTTP/2, 失败回落 HTTP/1.1
- `--http1.1` 强制 HTTP/1.1 (配置文件键为 `http11`; 与 `--http2/--http3` 冲突)
- `--http2` 要求协商出 HTTP/2, 谈不出就报错不下载
- `--http3` 先直连目标端口试 HTTP/3 (QUIC/UDP, 不做 Alt-Svc 发现), 传输失败回落 TCP 并锁定; `--http3-only` 只用 HTTP/3 不回落 (不能与代理同用)。TLS 参数 (`--cacert/--cert/--key/--insecure`) 对 QUIC 同样生效
- 状态码按 curl 语义: 默认保存响应体 (如 404 页面), 加 `-f/--fail` 后 >=400 报错且不落盘; 传输错误按 `--max-tries` 重试 (每次重发完整请求体)

```
goria -X POST --data "a=1" --data "b=2" -o resp.json https://api.example.com/submit
goria -F "name=goria" -F "file=@a.zip" https://example.com/upload
goria -I https://example.com/big.iso
goria --data-urlencode "q=a b&c" -o r.txt https://example.com/search
```
Ctrl+C 中断后重新运行相同命令即可续传; 开启会话持久化后可直接 `goria resume`。

## 原始 TCP 请求 (goria raw)

turl 风格的裸 TCP 工具：绕过 `net/http` 直接连接 `host:port` 收发原始字节，用于调试手写/畸形 HTTP 报文、查看原始响应或访问非 HTTP 协议。与下载引擎完全独立，不读配置文件与 `GORIA_*`，不分片、不显示进度条、不写 `.goria`、不进会话。

```
goria raw 127.0.0.1:80 --content "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"
goria raw 127.0.0.1:8080/hello --http GET
goria raw 127.0.0.1:8080/hello --http POST --content "a=1"
goria raw example.com:80 --content-file ./req.txt --timeout 3 -o resp.bin
goria raw 127.0.0.1:80 --http GET --hide-http-headers
```

- 目标地址：`host:port` 或 `[::1]:port`，也可带 `http://` 前缀与路径/查询串（`http://127.0.0.1:8080/a?b=1`）；前缀只用于拆出路径，裸 TCP 不做 TLS。
- 请求内容：
  - `-c/--content STRING`：解码 `\r` `\n` `\t` `\\` `\"` `\'` 转义（单遍解码，`\\n` 不会误变换行），未知转义原样保留；
  - `--content-file PATH`：按原始字节发送，不做转义；同时给出时 `--content` 优先；
  - 都未给出时从标准输入读取；若标准输入是终端，`--http` 模式按空请求体发送，raw 模式报错提示，不会像 turl 那样卡在等待输入。
- `--http METHOD`：自动拼装 `METHOD <path> HTTP/1.1`、`Host`、`User-Agent: goria/<version>`、`Accept: */*`、`Connection: close`、`Content-Length` 头，请求内容作为请求体；方法默认校验 `GET/POST/PUT/DELETE/PATCH/HEAD/OPTIONS/CONNECT/TRACE`，其它方法需加 `--force`。
- `--hide-http-headers`：去掉响应头只输出响应体（支持 `\r\n\r\n` 与 `\n\n` 分隔），解析不到头部结束标记时报错。
- 输出：默认把响应按原始字节写到标准输出（二进制安全，不追加换行）；`-o/--output PATH` 写文件，文件已存在时需 `--force` 才覆盖（与 turl 的交互式 O/A/C 提示不同，便于脚本使用）。
- 超时：`-t/--timeout` 默认 5 秒（支持小数，作用于连接、写入与每次读取）；设为 0 需加 `--force` 才允许无限等待。读取超时但已收到部分数据时保留已读字节并在 stderr 警告；连接失败/超时返回非零退出码。
- `--debug`：把解析后的地址、路径与请求内容打印到标准错误，不污染标准输出里的响应。

## 下载行为约定

- **文件名安全收口**: `-o`、远程文件名、`Content-Disposition` 与 Metalink 子文件名都会经 `safeRel` 清洗后限制在保存目录内 — 去掉盘符、前导 `/` 与 `..` 组件，`/` 和 `\` 都视为路径分隔符；清洗后为空则直接报错，不会写出保存目录之外。
- **分片区间校验**: 分段下载要求服务器返回 `206` 且 `Content-Range` 与请求区间逐字节一致；镜像忽略 `Range` 返回 `200` 时会立即失败并切换下一个镜像，不再把整文件写到某个分片偏移处。响应体按段长截断读取，服务器多发也不会覆写相邻分片。
- **校验与重跑**: `--checksum` 校验失败会删除控制文件并报错；重跑时若已存在同大小文件但校验不通过，会强制重新下载修复，而不是跳过并报成功。HLS 校验失败会同时清理分片目录与清单，避免复用坏产物。
- **任务去重与输出冲突**: 同一批任务中规范化后相同的地址只下一次（`goria -o x URL URL` 可正常使用）；两个不同来源落到同一输出路径时，后到的任务立即失败并提示文件已被占用，不会并发写坏同一文件。
- **参数优先级**: 命令行 > 环境变量 `GORIA_*` > 配置文件 > 默认值。curl 别名（`--output-dir`、`-A/--agent`、`--proxy`、`--limit-rate`、`--parallel-max`、`--retry`）仅当来源层级严格高于主参数时才覆盖；同层时主参数优先（例如 `-d` 胜过配置里的 `output-dir`，同时给出 `-d x --output-dir y` 取 `x`）。
- **全局连接上限**: `--max-connections N`（也可配置或 `GORIA_MAX_CONNECTIONS`，0 不限制）限制所有任务请求与分片连接的总数；等待名额期间可被 Ctrl+C 取消。BT 连接的 torrent 协议不走该上限。
- **可取消的重试等待**: 探测、分片、HEAD 与单连接请求的重试退避都监听 `ctx.Done()`，Ctrl+C 后无需等待剩余退避时间即可退出。

## BitTorrent 选择性下载

`--select-files` 只下载种子中指定序号的文件，序号从 0 开始，支持逗号分隔与闭区间，`7-` 表示从 7 到最后一个文件:

```
goria ./pack.torrent --select-files 0,3-5
goria ./pack.torrent --select-files 7-
```

- 未选中的文件优先级被置为 `none`，不会请求其分片；进度总量与 `--seed-ratio` 的分享率均按选中文件字节数计算。
- 越界、倒序区间、空项或非数字序号会在启动校验或元数据就绪后明确报错。
- 该选项仅对 BT 任务生效；磁力链接需拿到元数据后才能校验序号范围。

## 结果报告

`--write-log PATH` (也可配置文件 `write-log` 或环境变量 `GORIA_WRITE_LOG`) 在全部任务结束后写出一份 JSON 报告, 便于脚本判断成败:

- 顶层: `version`、`startedAt`、`finishedAt`、`total`、`succeeded`、`failed`、`interrupted`, 以及 `results` 数组
- 每个任务: `gid`、`uri`、`kind`、`name`、`state` (`done` / `failed` / `interrupted`)、`bytes`、`total`、`error`
- 父目录不存在时自动创建; 先写 `.tmp` 再 rename, 不会留下半截 JSON。被 Ctrl+C 中断时同样写出, 未完成任务标记为 `interrupted`

## 会话持久化

- `--save-session PATH` (也可写入配置文件或环境变量 `GORIA_SAVE_SESSION`): 启动时、每 5 秒、退出/中断时保存未完成任务及其参数 (dir / -o / checksum / header), 默认关闭。进程被强杀最多丢失一个保存周期的状态。
- `goria resume`: 从 `~/.config/goria/session.json` (或 `--save-session` 指定的文件) 恢复未完成任务, 可在命令后追加新任务; 恢复后继续写回同一会话文件。
- 会话只记录任务列表, 字节级进度仍由 `.goria` 控制文件负责: 恢复后 HTTP 从断点续传, 已完成的文件自动跳过, BT 重新校验已有分块后继续下载。
- resume 的全局选项 (限速、并发数等) 以当前配置文件/环境变量为准; 每任务的目录与下载参数从会话恢复。BT 任务统一使用当前全局目录 (DataDir 是客户端级设置)。
