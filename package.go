// Package wecom 为 Laravel Go 应用提供企业微信智能机器人 WebSocket 长连接协议扩展包：
// 通过 laravel.Package 接入应用容器、出站 HTTP/WebSocket 客户端、Redis 分布式租约锁、
// 跨实例消息总线与长连接监管器，并暴露零框架依赖的子包 aibot（github.com/runforyou-ai/laravel-go-wecom/aibot）。
//
// 在 bootstrap/app.go 中安装扩展包：
//
//	laravel.Options{
//		Packages: []laravel.Package{
//			wecom.New(),
//		},
//	}
package wecom

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/redis"

	"github.com/runforyou-ai/laravel-go-wecom/aibot"
)

const (
	// DefaultWSURLEnv 是默认读取自定义企业微信长连接 WebSocket 地址的环境变量名。
	DefaultWSURLEnv = "WECOM_WS_URL"
	// DefaultKeyPrefix 是 Redis 分布式锁与消息总线频道的默认前缀。
	DefaultKeyPrefix = "wecom:"
)

// Config 定义 wecom 扩展包的接入地址、出站传输客户端与 Redis 高可用托管配置。
type Config struct {
	DefaultWSURL    string       // 默认 WebSocket 接入地址；留空时读取 WSURLEnv，仍为空则回退至 aibot.DefaultWSURL
	WSURLEnv        string       // 读取默认 WebSocket 地址的环境变量名，默认 WECOM_WS_URL
	MediaHTTPClient *http.Client // 可选：用于媒体下载的出站 HTTP 客户端（如带 SSRF 防护与 30s 超时）
	WSHTTPClient    *http.Client // 可选：用于 WebSocket 建链的 HTTP 客户端（如带 SSRF 防护、无总请求超时）
	RedisConnection string       // Laravel 命名 Redis 连接名；留空使用 "default"
	KeyPrefix       string       // Redis 锁与消息总线前缀，默认 "wecom:"
	Locker          Locker       // 可选：显式注入分布式锁；留空时在 Redis 可用时自动构建 RedisLocker
	Bus             Bus          // 可选：显式注入跨实例消息总线；留空时在 Redis 可用时自动构建 RedisBus
}

// DefaultConfig 返回 wecom 扩展包的默认配置。
func DefaultConfig() Config {
	return Config{
		WSURLEnv:  DefaultWSURLEnv,
		KeyPrefix: DefaultKeyPrefix,
	}
}

// Validate 校验 Config 字段取值是否合法。
func (c Config) Validate() error {
	return aibot.ValidateWSURL(c.DefaultWSURL)
}

// Package 向 Laravel Go 应用注册企业微信长连接协议服务与分布式锁/总线能力。
type Package struct {
	configure []func(cfg *Config)

	mu              sync.RWMutex
	cfg             Config
	mediaHTTPClient *http.Client
	wsHTTPClient    *http.Client
}

// New 创建 wecom 扩展包实例；可选的 configure 回调依次覆盖默认配置。
func New(configure ...func(cfg *Config)) *Package {
	return &Package{configure: configure}
}

// Register 幂等解析配置、初始化默认 HTTP 客户端并将自身注册到 Laravel Go 应用服务容器中。
// 配置按默认配置 -> app.Env() 环境变量 -> configure 回调的顺序生效。
func (p *Package) Register(app *laravel.Registrar) error {
	cfg := DefaultConfig()
	if app.Env() != nil && strings.TrimSpace(cfg.WSURLEnv) != "" {
		cfg.DefaultWSURL = strings.TrimSpace(app.Env().String(cfg.WSURLEnv, ""))
	}
	envWSURL := cfg.DefaultWSURL
	defaultEnvName := cfg.WSURLEnv

	for _, change := range p.configure {
		if change != nil {
			change(&cfg)
		}
	}
	if app.Env() != nil && cfg.WSURLEnv != defaultEnvName && cfg.DefaultWSURL == envWSURL {
		if envName := strings.TrimSpace(cfg.WSURLEnv); envName != "" {
			cfg.DefaultWSURL = strings.TrimSpace(app.Env().String(envName, ""))
		} else {
			cfg.DefaultWSURL = ""
		}
	}

	cfg.DefaultWSURL = strings.TrimSpace(cfg.DefaultWSURL)
	if cfg.DefaultWSURL == "" {
		cfg.DefaultWSURL = aibot.DefaultWSURL
	}
	cfg.RedisConnection = strings.TrimSpace(cfg.RedisConnection)
	if strings.TrimSpace(cfg.KeyPrefix) == "" {
		cfg.KeyPrefix = DefaultKeyPrefix
	}
	if err := cfg.Validate(); err != nil {
		return err
	}

	mediaClient := cfg.MediaHTTPClient
	if mediaClient == nil {
		mediaClient = &http.Client{Timeout: 30 * time.Second}
	}
	wsClient := cfg.WSHTTPClient
	if wsClient == nil {
		wsClient = &http.Client{}
	}

	p.mu.Lock()
	p.cfg = cfg
	p.mediaHTTPClient = mediaClient
	p.wsHTTPClient = wsClient
	p.mu.Unlock()

	app.Services(p)
	return nil
}

// From 从 Laravel Go 应用或请求上下文中取出已注册的 *Package 实例。
func From(ctx context.Context) *Package {
	return laravel.ServicesOf[*Package](ctx)
}

// Config 返回当前生效配置的副本。
func (p *Package) Config() Config {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.cfg
}

// EffectiveWSURL 返回最终生效的 WebSocket 地址；override 非空时优先使用 override。
func (p *Package) EffectiveWSURL(override string) string {
	if trimmed := strings.TrimSpace(override); trimmed != "" {
		return trimmed
	}
	if base := strings.TrimSpace(p.Config().DefaultWSURL); base != "" {
		return base
	}
	return aibot.DefaultWSURL
}

// MediaHTTPClient 返回用于下载企微媒体的出站 HTTP 客户端。
func (p *Package) MediaHTTPClient() *http.Client {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.mediaHTTPClient
}

// WSHTTPClient 返回用于建立 WebSocket 长连接的出站 HTTP 客户端。
func (p *Package) WSHTTPClient() *http.Client {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.wsHTTPClient
}

// FetchMedia 使用扩展包托管的 MediaHTTPClient 拉取并按需解密企微媒体。
func (p *Package) FetchMedia(ctx context.Context, ref aibot.MediaSourceRef, maxBytes int64) (*aibot.FetchedMedia, error) {
	return aibot.FetchMedia(ctx, p.MediaHTTPClient(), ref, maxBytes)
}

// RedisClient 从 Laravel Go 上下文中解析 wecom 使用的 Redis 客户端；未配置可用 Redis 连接时返回 nil, false。
func (p *Package) RedisClient(ctx context.Context) (redis.Client, bool) {
	cfg := p.Config()
	connName := cfg.RedisConnection
	if connName == "" {
		connName = "default"
	}
	appCfg := config.From(ctx)
	if appCfg == nil {
		return nil, false
	}
	connCfg, ok := appCfg.Redis.Connections[connName]
	if !ok || (strings.TrimSpace(connCfg.URL) == "" && len(connCfg.Cluster) == 0) {
		return nil, false
	}
	mgr := redis.Manager(ctx)
	if mgr == nil {
		return nil, false
	}
	client, err := mgr.Client(connName)
	if err != nil || client == nil {
		return nil, false
	}
	return client, true
}

// Locker 返回分布式独占租约锁：优先使用显式注入的 Config.Locker，否则在 Redis 可用时返回 RedisLocker。
func (p *Package) Locker(ctx context.Context) Locker {
	cfg := p.Config()
	if cfg.Locker != nil {
		return cfg.Locker
	}
	client, ok := p.RedisClient(ctx)
	if !ok {
		return nil
	}
	return NewRedisLocker(client, cfg.KeyPrefix+"lock:")
}

// Bus 返回跨实例消息总线：优先使用显式注入的 Config.Bus，否则在 Redis 可用时返回 RedisBus。
func (p *Package) Bus(ctx context.Context) Bus {
	cfg := p.Config()
	if cfg.Bus != nil {
		return cfg.Bus
	}
	client, ok := p.RedisClient(ctx)
	if !ok {
		return nil
	}
	return NewRedisBus(client, cfg.KeyPrefix+"bus:")
}
