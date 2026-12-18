# laravel-go-wecom

面向 [Laravel for Go](https://go.laravel.com) 的企业微信智能机器人（WebSocket 长连接）扩展包，采用双层解耦结构：

- 根包 `github.com/runforyou-ai/laravel-go-wecom`（包名 `wecom`）：实现 `laravel.Package`，提供应用容器接入、出站 HTTP/WebSocket 客户端托管、多实例独占租约锁（`RedisLocker`）、跨实例 RPC/控制消息总线（`RedisBus` / `MemoryBus`）与长连接监管器（`Supervisor`）。
- 纯 Go 子包 `github.com/runforyou-ai/laravel-go-wecom/aibot`（包名 `aibot`）：零框架依赖，提供企业微信智能机器人长连接客户端、协议帧定义、三步分片媒体上传、AES-256-CBC 加密媒体拉取解密与群 `@` 提及格式化工具。

## 特性

- **完整企微智能机器人长连接协议**：支持 `aibot_subscribe` 鉴权、30 秒 `ping` 心跳、并发写序列化、`req_id` 请求-回执配对与 FIFO 唤醒、被动回复 `aibot_respond_msg` 幂等认领、欢迎语 `aibot_respond_welcome_msg`、主动发送 `aibot_send_msg` 以及 `init -> chunk -> finish` 三步分片上传。
- **加密媒体安全拉取与解密**：内置 `aibot.FetchMedia` 与 `DecryptAES256CBC`，支持流式体积限额拦截与 PKCS#7（含企微 32 字节块填充）校验解密。
- **多实例单活与跨实例路由**：内置基于 `go.laravel.com/redis`（兼容单机与 Redis Cluster）的 `RedisLocker` 与 `RedisBus`，配合泛型 `Supervisor` 实现全集群单活长连接、指数退避重连、认证失败熔断与跨实例控制广播/发送转发。

## 安装与接入

```shell
go get github.com/runforyou-ai/laravel-go-wecom
```

在 `bootstrap/app.go` 中注册扩展包：

```go
package bootstrap

import (
	"net/http"
	"time"

	wecom "github.com/runforyou-ai/laravel-go-wecom"
	laravel "go.laravel.com"
)

func Options() laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{
			wecom.New(func(cfg *wecom.Config) {
				cfg.MediaHTTPClient = &http.Client{Timeout: 30 * time.Second}
				cfg.WSHTTPClient = &http.Client{}
			}),
		},
	}
}
```

从上下文中取出扩展包及 Redis 锁与消息总线：

```go
pkg := wecom.From(ctx)
locker := pkg.Locker(ctx)
bus := pkg.Bus(ctx)
```

## 环境变量

| 变量 | 说明 | 默认值 |
| :--- | :--- | :--- |
| `WECOM_WS_URL` | 自定义企业微信智能机器人 WebSocket 长连接地址 | `wss://openws.work.weixin.qq.com` |
