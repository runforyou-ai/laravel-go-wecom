package wecom_test

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/laraveltest"

	wecom "github.com/runforyou-ai/laravel-go-wecom"
	"github.com/runforyou-ai/laravel-go-wecom/aibot"
)

func newTestApp(t *testing.T, extraEnv map[string]string, pkgOpts ...func(*wecom.Config)) *laraveltest.Client {
	t.Helper()
	env := map[string]string{
		"APP_ENV":              "testing",
		"DATABASE_URL":         "",
		"BROADCAST_CONNECTION": "discard",
		"CACHE_STORE":          "memory",
		"FEATURE_STORE":        "memory",
		"MAIL_MAILER":          "log",
		"OTEL_SDK_DISABLED":    "true",
		"QUEUE_CONNECTION":     "sync",
		"SESSION_DRIVER":       "memory",
		"WORKFLOW_STORE":       "memory",
	}
	for k, v := range extraEnv {
		env[k] = v
	}
	return laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{wecom.New(pkgOpts...)},
	}, laraveltest.Env(env))
}

func TestPackageRegistrationAndConfig(t *testing.T) {
	t.Parallel()

	if err := wecom.DefaultConfig().Validate(); err != nil {
		t.Fatalf("DefaultConfig().Validate() 失败: %v", err)
	}
	bad := wecom.DefaultConfig()
	bad.DefaultWSURL = "https://not-ws.example"
	if err := bad.Validate(); err == nil {
		t.Fatal("非 ws/wss 地址应校验失败")
	}

	mediaCli := &http.Client{Timeout: 45 * time.Second}
	wsCli := &http.Client{}
	var seenEnvWS string
	app := newTestApp(t, map[string]string{
		wecom.DefaultWSURLEnv: "wss://private-wecom.example/ws",
		"REDIS_URL":           "redis://127.0.0.1:6379",
	}, func(cfg *wecom.Config) {
		seenEnvWS = cfg.DefaultWSURL
		cfg.MediaHTTPClient = mediaCli
		cfg.WSHTTPClient = wsCli
	})
	if seenEnvWS != "wss://private-wecom.example/ws" {
		t.Fatalf("configure 回调期望先读取到环境变量 WS 地址，实际 %q", seenEnvWS)
	}

	pkg := wecom.From(app.Context())
	if pkg.EffectiveWSURL("") != "wss://private-wecom.example/ws" {
		t.Fatalf("EffectiveWSURL = %q", pkg.EffectiveWSURL(""))
	}
	if pkg.EffectiveWSURL("wss://override.example/ws") != "wss://override.example/ws" {
		t.Fatalf("EffectiveWSURL override failed")
	}
	if pkg.MediaHTTPClient() != mediaCli || pkg.WSHTTPClient() != wsCli {
		t.Fatal("HTTPClient 未按配置透传")
	}
	if pkg.Locker(app.Context()) == nil {
		t.Fatal("配置 REDIS_URL 时 Locker 不应为 nil")
	}
	if pkg.Bus(app.Context()) == nil {
		t.Fatal("配置 REDIS_URL 时 Bus 不应为 nil")
	}

	clearedApp := newTestApp(t, map[string]string{
		wecom.DefaultWSURLEnv: "wss://private-wecom.example/ws",
	}, func(cfg *wecom.Config) {
		cfg.DefaultWSURL = ""
	})
	if got := wecom.From(clearedApp.Context()).EffectiveWSURL(""); got != aibot.DefaultWSURL {
		t.Fatalf("清空 DefaultWSURL 后期望回退默认地址 %q，实际 %q", aibot.DefaultWSURL, got)
	}
}

func TestMemoryBusPubSubAndRequestReply(t *testing.T) {
	t.Parallel()

	bus := wecom.NewMemoryBus()
	ctx := context.Background()

	gotPub := make(chan string, 1)
	pubSub, err := bus.Subscribe(ctx, "wecom.ctrl.bot1", func(data []byte) {
		gotPub <- string(data)
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = pubSub.Unsubscribe() }()

	if err := bus.Publish(ctx, "wecom.ctrl.bot1", []byte("restart")); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	select {
	case v := <-gotPub:
		if v != "restart" {
			t.Fatalf("got %q, want restart", v)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for pubsub")
	}

	if _, err := bus.Request(ctx, "wecom.send.none", []byte("hi")); !errors.Is(err, wecom.ErrNoResponders) {
		t.Fatalf("expected ErrNoResponders, got %v", err)
	}

	reqSub, err := bus.SubscribeRequest(ctx, "wecom.send.bot1", func(_ context.Context, data []byte) []byte {
		return append([]byte("ack:"), data...)
	})
	if err != nil {
		t.Fatalf("SubscribeRequest: %v", err)
	}
	defer func() { _ = reqSub.Unsubscribe() }()

	resp, err := bus.Request(ctx, "wecom.send.bot1", []byte("hello"))
	if err != nil || string(resp) != "ack:hello" {
		t.Fatalf("Request got (%q, %v)", string(resp), err)
	}
}

func TestSupervisorLifecycleUpdateRestartAndStop(t *testing.T) {
	t.Parallel()

	type botSpec struct {
		token   string
		welcome string
	}

	var (
		mu       sync.Mutex
		desired  = map[string]botSpec{"b1": {token: "t1", welcome: "hi"}}
		runs     atomic.Int32
		updated  = make(chan string, 2)
		stopped  = make(chan error, 2)
		runStart = make(chan int32, 4)
	)

	sup := wecom.NewSupervisor(wecom.SupervisorOptions[string, botSpec]{
		SyncInterval:   50 * time.Millisecond,
		InitialBackoff: 10 * time.Millisecond,
		Equal: func(a, b botSpec) bool {
			return a == b
		},
		OnUpdate: func(_ string, spec botSpec) {
			updated <- spec.welcome
		},
		Load: func(_ context.Context) (map[string]botSpec, error) {
			mu.Lock()
			defer mu.Unlock()
			cp := make(map[string]botSpec, len(desired))
			for k, v := range desired {
				cp[k] = v
			}
			return cp, nil
		},
		Run: func(ctx context.Context, _ string, spec botSpec, ready func()) error {
			n := runs.Add(1)
			ready()
			runStart <- n
			if spec.token == "bad" {
				return wecom.ErrStop
			}
			<-ctx.Done()
			return ctx.Err()
		},
		OnError: func(_ context.Context, _ string, _ botSpec, err error) {
			stopped <- err
		},
	})

	runCtx, cancel := context.WithCancel(context.Background())
	doneCh := make(chan error, 1)
	go func() { doneCh <- sup.Run(runCtx) }()

	select {
	case <-runStart:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for initial run")
	}

	// 热更新 welcome 应触发 OnUpdate 且保持运行。
	mu.Lock()
	desired["b1"] = botSpec{token: "t1", welcome: "welcome-2"}
	mu.Unlock()
	sup.Wake()
	select {
	case w := <-updated:
		if w != "welcome-2" {
			t.Fatalf("unexpected welcome update: %q", w)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for OnUpdate")
	}

	// Restart 应触发第二次运行。
	sup.Restart("b1")
	select {
	case n := <-runStart:
		if n < 2 {
			t.Fatalf("expected run count >= 2, got %d", n)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for restart run")
	}

	cancel()
	select {
	case <-doneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for supervisor shutdown")
	}
}
