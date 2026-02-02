# okhttp-go

## Guide

本库是一个基于 net.Conn 的 HTTP 客户端实现，不依赖 net/http.Client。支持拦截器、重试/重定向、连接池、磁盘/内存缓存、TLS、HTTP/2 多路复用、h2c（prior knowledge）、代理、可插拔 DNS、自动压缩解压、事件监控等。

### 快速开始

```golang
client := okhttp.NewClient(okhttp.Options{})
resp, err := client.Get("https://www.baidu.com")
if err != nil {
  panic(err)
}
defer resp.Body.Close()
data, _ := io.ReadAll(resp.Body)
fmt.Println(string(data))
```

运行示例：

```shell
go run ./examples/baidu
```

### Request 与协议判断

```golang
req, _ := okhttp.NewRequest("GET", "https://example.com", nil)
resp, _ := client.Do(req)
defer resp.Body.Close()
fmt.Println(req.FinalProto(), req.IsHTTP2())
```

### 流式请求 Body

```golang
req, _ := okhttp.NewRequestReader("POST", url, reader)
req.Header.Set("Content-Type", "application/json")
resp, _ := client.Do(req)
```

### 自动解压 / 压缩请求 Body

- 默认会自动加 `Accept-Encoding: gzip, deflate, br, zstd` 并透明解压响应。
- 如需禁用，设置 `Accept-Encoding: identity`。

```golang
req, _ := okhttp.NewRequestGzip("POST", url, []byte("payload"))
resp, _ := client.Do(req)
```

### HTTP/2 与 h2c

```golang
client := okhttp.NewClient(okhttp.Options{
  TLSConfig: &tls.Config{InsecureSkipVerify: true},
  EnableH2C: true, // http 明文 h2c prior knowledge
})
```

HTTP/2 会进行多路复用；当 TLS 证书满足条件且目标共享 IP 时可进行连接合并（coalescing）。

### 代理

```golang
client := okhttp.NewClient(okhttp.Options{
  ProxyURL: "http://user:pass@127.0.0.1:8080",
})
```

### 自定义 DNS

```golang
client := okhttp.NewClient(okhttp.Options{
  Resolver: okhttp.IPv4OnlyResolver{}, // 或自定义 resolver
})
```

### 缓存（内存/磁盘）

```golang
cache := okhttp.NewMemoryCache(100)
client := okhttp.NewClient(okhttp.Options{Cache: cache})
```

磁盘缓存：

```golang
cache, _ := okhttp.NewDiskCache("cache-dir")
client := okhttp.NewClient(okhttp.Options{Cache: cache})
```

缓存支持 ETag/If-Modified-Since、Vary、max-age、max-stale、min-fresh、only-if-cached、stale-if-error 等语义。

### 事件监控（EventListener）

```golang
client := okhttp.NewClient(okhttp.Options{
  EventListenerFactory: func(req *okhttp.Request) okhttp.EventListener {
    return myListener{}
  },
})
```

### 重试/重定向

```golang
client := okhttp.NewClient(okhttp.Options{
  Retry: okhttp.RetryConfig{MaxRetries: 3},
  Redirect: okhttp.RedirectConfig{MaxRedirects: 5},
})
```

### 认证（401/407 Follow-up）

```golang
client := okhttp.NewClient(okhttp.Options{
  Authenticator: myAuth,
  ProxyAuthenticator: myProxyAuth,
})
```

### TLS 安全（证书 Pinning / HostnameVerifier）

```golang
pinner, _ := okhttp.NewCertificatePinner(map[string][]string{
  "example.com": {"sha256/...."},
})
client := okhttp.NewClient(okhttp.Options{
  TLSConfig: &tls.Config{},
  CertificatePinner: pinner,
  HostnameVerifier: myVerifier,
})
```

### 连接池与超时

```golang
client := okhttp.NewClient(okhttp.Options{
  Timeout: 30 * time.Second,
  ConnPool: okhttp.ConnPoolConfig{
    MaxIdleConns: 100,
    MaxIdleConnsPerHost: 10,
    IdleConnTimeout: 90 * time.Second,
    DialTimeout: 10 * time.Second,
  },
})
```

主动关闭空闲连接：

```golang
client.CloseIdleConnections()
```

## 0.6.2 update

已在复用 pooledConn 前做健康检查：如果 socket 已关闭或出现错误，就不会复用而是新建连接。

实现要点

- 在 connPool.get 中引入 isPooledConnHealthy
- 通过 SetReadDeadline(time.Now()) + bufio.Reader.Peek(1) 判断：
  - 超时 => 连接可用
  - 有数据/EOF/其他错误 => 不可复用，直接关闭

变更位置

- connpool.go（新增健康检查逻辑）

已添加只支持 IPv4 的 DNSResolver 实现，并补了测试。

新增内容

- IPv4OnlyResolver（dns.go）：过滤掉 IPv6 地址；若无 IPv4 则返回错误
- 测试：dns_test.go

用法示例

```golang
client := okhttp.NewClient(okhttp.Options{
  Resolver: okhttp.IPv4OnlyResolver{},
})
```

IPAddr.To4() 对 IPv4‑mapped IPv6（例如 ::ffff:127.0.0.1）会得到相同的 IPv4 字节，所以可能重复。
已在 IPv4OnlyResolver 中做去重：按 ip4.String() 去重，保留最先出现的。

改动

- dns.go：IPv4OnlyResolver 去重
- dns_test.go：新增 IPv4‑mapped IPv6 重复场景

## 0.6.1 update

已在 Request 上增加“最终协议”信息，并在网络/缓存路径上设置。现在可以通过 req.FinalProto() 或 req.IsHTTP2() 判断最终协议是 HTTP/1.1 还是 HTTP/2。

新增接口

- Request.FinalProto() string
- Request.IsHTTP2() bool

设置时机

- HTTP/1.1：在发送请求头前设置
- HTTP/2：在发送请求头前设置
- 缓存命中/304 复用：在生成响应时设置

涉及文件

- request.go（字段与方法）
- transport.go（HTTP/1.1）
- h2.go（HTTP/2）
- cache.go（缓存路径）

## 0.6 update

已新增 EventListener 监控接口，并在 DNS、TCP、TLS、请求/响应头与 body 的关键点进行回调，设计风格参考 OkHttp 的 EventListener。

新增 API

- EventListener 接口：全链路事件回调
- EventListenerFactory：按请求生成监听器
- Options.EventListenerFactory：配置入口
- 默认 NopEventListener

触发点覆盖

- DNS：DnsStart/DnsEnd
- TCP 连接：ConnectStart/ConnectEnd
- TLS 握手：SecureConnectStart/SecureConnectEnd
- 请求：RequestHeadersStart/End、RequestBodyStart/End
- 响应：ResponseHeadersStart/End、ResponseBodyStart/End
- 调用：CallStart/CallEnd/CallFailed

实现位置

- 接口与默认实现：event_listener.go
- 事件 body 包装器：event_body.go
- 钩子调用：client.go, dns.go, transport.go, h2.go

用法示例

```golang
client := okhttp.NewClient(okhttp.Options{
  EventListenerFactory: func(req *okhttp.Request) okhttp.EventListener {
    return myListener{}
  },
})
```

测试

- go test ./...

说明

- 事件与网络真实流程绑定：缓存命中不会触发 DNS/连接/请求发送等网络事件（与 OkHttp 类似）。
- HTTP/2 与 h2c 同样可触发请求/响应相关事件。

## 0.5.2 update

已完成：新增 zstd 支持，并为 Request 构造提供多种压缩格式的便捷 API（bytes 与流式 reader 两类）。

新增 API

- 通用：
  - NewRequestCompressed(method, rawurl, encoding string, body []byte)
  - NewRequestReaderCompressed(method, rawurl, encoding string, body io.Reader)
- 便捷：
  - NewRequestGzip / NewRequestDeflate / NewRequestBrotli / NewRequestZstd
  - NewRequestReaderGzip / NewRequestReaderDeflate / NewRequestReaderBrotli / NewRequestReaderZstd

新增/更新支持

- 自动解压增加 zstd（Content-Encoding: zstd / x-zstd）
- 默认 Accept-Encoding 变为 gzip, deflate, br, zstd

测试

- 增加 zstd 自动解压测试
- 增加各类压缩请求（bytes + reader）验证
- go test ./... 通过

依赖

- 新增 github.com/klauspost/compress/zstd

## 0.5.1 update

Moved auto‑decompression into an internal interceptor (as requested) and removed direct decode calls from the transport/h2 paths. Now the interceptor sets default Accept-Encoding when absent, marks the
request for auto‑decode, and transparently decodes responses (gzip/deflate/br). Cached responses still pass through the interceptor.

Key changes

- Added compression interceptor: compression.go
- Inserted interceptor into chain (after retry/redirect, before cache): client.go
- Removed decode calls from transport/H2: transport.go, h2.go

## 0.5 update

Added automatic handling of common HTTP compression formats (gzip/deflate/brotli) with transparent decoding when the client sets Accept-Encoding, plus tests and a new brotli dependency.

What changed

- Default Accept-Encoding is set to gzip, deflate, br when not provided; auto‑decompression is only applied in that case.
- Response bodies are transparently decoded based on Content-Encoding, and headers (Content-Encoding, Content-Length, Transfer-Encoding) are stripped after decode.
- Added brotli support via github.com/andybalholm/brotli.
- Tests cover gzip and brotli auto‑decode.

Key files

- compression.go (new): decoding pipeline + default Accept‑Encoding
- client.go: sets default Accept-Encoding / UA before interceptors
- transport.go, h2.go: apply decode before returning response
- client_test.go: gzip/brotli auto‑decode tests
- go.mod, go.sum: brotli dependency

Tests run

- go test ./...

Notes

- If you set your own Accept-Encoding, auto‑decompression is disabled (raw body is returned).
- To disable compression explicitly, set Accept-Encoding: identity on the request.

## 0.4.1 update

Added default User‑Agent support and made it configurable.

What changed

- Default UA is now applied automatically when the request doesn’t set one.
- New option: Options.UserAgent (defaults to "okhttp-go").
- Test added: TestDefaultUserAgent.

Key edits

- options.go adds UserAgent defaulting to "okhttp-go"
- client.go stores userAgent
- transport.go injects UA if absent
- client_test.go validates default UA

Usage

```golang
client := okhttp.NewClient(okhttp.Options{
  UserAgent: "myapp/1.2.3",
})
```

## 0.4 update

Added a DNS customization API and wired it into the dialing path so you can control how hostnames are resolved before TCP connect. This works for both direct and proxy connections and keeps the
net.Conn‑based stack intact.

What changed

- New resolver interface and helpers: dns.go
- Client options/fields updated: options.go, client.go
- Dial path now uses resolver when provided: transport.go
- Added coverage for custom resolver: client_test.go

How to use
You can pass either a custom resolver implementation or a *net.Resolver (with its own Dial). Example:

```golang
r := &net.Resolver{
  PreferGo: true,
  Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
    // send DNS to a custom server, DoH, etc.
    d := net.Dialer{}
    return d.DialContext(ctx, "udp", "8.8.8.8:53")
  },
}

client := okhttp.NewClient(okhttp.Options{
  Resolver: r,
})
```

Or a minimal resolver:

```golang
type staticResolver struct{ 
  ip net.IP 
}

func (s staticResolver) LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error) {
  return []net.IPAddr{{IP: s.ip}}, nil
}
```

## 0.3 update

HTTP/2 is now a persistent, multiplexed connection (single h2 connection with concurrent streams), h2c prior‑knowledge is supported via Options.EnableH2C, and cache logic now honors Vary plus conditional
revalidation with ETag/If‑Modified‑Since (including disk cache metadata). Tests were expanded to cover multiplexing, h2c, and Vary; all pass.

Key changes and where/why

- HTTP/2 multiplexer + pool: h2.go, h2_pool.go
    - Dedicated h2 client with stream map + read loop; writes are synchronized; streams are multiplexed on one conn.
- Transport selection & ALPN routing: transport.go
    - HTTPS: reuse pooled h2 connection when ALPN negotiates h2; otherwise HTTP/1.1.
    - HTTP with EnableH2C: uses h2c prior‑knowledge (cleartext) and skips HTTP/1.1.
- Cache Vary + revalidation: cache.go
    - Parses Vary, stores vary values, avoids mismatched reuse, and updates metadata on 304.
    - Disk cache meta now persists Vary and VaryValues.
- Client options: options.go, client.go
    - Added EnableH2C and h2 pool lifecycle.

Tests added/updated

- TestHTTP2Multiplex, TestH2C, TestCacheVary in client_test.go
- Full test suite passes.

## 0.2 update

remind：核心传输仍然只用 net.Conn（没有用 net/http/http.Client），新增 HTTP/2、代理、流式 body、磁盘缓存 + ETag/If-Modified-Since 语义。并把 API 调整为更 Go‑style 的流式读写。

关键变更

- HTTP/2：新增 h2.go，基于 golang.org/x/net/http2 + hpack，TLS + ALPN 协商到 h2 时走 HTTP/2
- 代理：Options.ProxyURL，支持 HTTP 代理与 HTTPS CONNECT
- 流式 body：Request.Body / Response.Body 全部为 io.ReadCloser
- 磁盘缓存：DiskCache（NewDiskCache(dir)），支持 ETag/If‑Modified‑Since 复用与 304
- 缓存语义：Cache-Control: max-age / no-store / no-cache + Expires，GET 条件请求
- 连接池：HTTP/1.1 keep‑alive + LRU 逻辑延续

文件位置

- 传输与 HTTP/2：transport.go, h2.go, response_body.go, proxy.go
- 请求/响应/配置：request.go, response.go, options.go, client.go
- 缓存：cache.go（含 DiskCache + ETag/If‑Modified‑Since）
- 示例/测试：examples/baidu/main.go, client_test.go
- 依赖更新：go.mod, go.sum

使用示例

- 代理

```golang
client := okhttp.NewClient(okhttp.Options{
    ProxyURL: "http://user:pass@127.0.0.1:8080",
})
```

- 磁盘缓存

```golang
cache, _ := okhttp.NewDiskCache("cache-dir")
client := okhttp.NewClient(okhttp.Options{Cache: cache})
```

- 流式 body（请求/响应）

```golang
req, _ := okhttp.NewRequestReader("POST", url, reader)
resp, _ := client.Do(req)
defer resp.Body.Close()
data, _ := io.ReadAll(resp.Body)
```

测试与示例

```shell
go test ./...
go run ./examples/baidu
```

小结 / 限制说明

- HTTP/2 目前是「单请求/单连接」模式（未做多路复用与 server push）
- HTTP/2 仅 TLS+ALPN；不支持 h2c
- 缓存目前只对 GET 生效，未实现 Vary

## 0.1 update

纯 net.Conn（TCP Socket）实现，核心库代码不再使用 net/http。实现了拦截器链、重试/重定向、连接池、内存缓存、TLS；example 用 https://www.baidu.com，测试可跑通。

实现说明

- 纯 Socket 传输与解析：transport.go 使用 net.Conn + bufio + textproto 完成 HTTP/1.1 请求/响应处理
- 连接池与 keep-alive：connpool.go
- 请求/响应与 Header 定义：request.go, response.go, header.go
- 重试/重定向：retry_redirect.go
- 缓存：cache.go
- 客户端入口：client.go, options.go

路径与改动点

- 新核心实现文件：transport.go, connpool.go, request.go, response.go, header.go
- 入口与配置：client.go, options.go
- 逻辑拦截器/缓存：retry_redirect.go, cache.go
- 示例：examples/baidu/main.go
- 测试：client_test.go
