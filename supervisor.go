package wecom

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrStop 由 Run 回调返回，指示监管器立即停止当前工作项并等待下一次全量对账或配置变更。
	ErrStop = errors.New("wecom: stop supervised worker")
	// ErrRestart 由 Run 回调返回，指示监管器跳过退避立即重建当前工作项。
	ErrRestart = errors.New("wecom: restart supervised worker")
)

// SupervisorOptions 配置通用长连接监管器的分布式锁、对账周期、退避参数与业务回调。
type SupervisorOptions[K comparable, Spec any] struct {
	Locker         Locker                                                          // 可选分布式独占锁；为空时单机直接运行
	LockName       func(K) string                                                  // 为每个工作项生成分布式锁键名
	LeaseTTL       time.Duration                                                   // 分布式锁租约时长，默认 45s
	SyncInterval   time.Duration                                                   // 周期对账目标集合的间隔，默认 15s
	AcquireWait    time.Duration                                                   // 未抢到锁时的等待重试间隔，默认 10s
	LostWait       time.Duration                                                   // 锁租约丢失后的等待重试间隔，默认 2s
	InitialBackoff time.Duration                                                   // 异常退出后的初始指数退避时长，默认 2s
	MaxBackoff     time.Duration                                                   // 异常退出后的最大退避时长，默认 1m
	Equal          func(a, b Spec) bool                                            // 判断同一工作项的新旧规格是否等价
	OnUpdate       func(key K, spec Spec)                                          // 规格变更时的热更新回调
	Load           func(ctx context.Context) (map[K]Spec, error)                   // 加载当前期望运行的工作项全集
	Run            func(ctx context.Context, key K, spec Spec, ready func()) error // 运行单个工作项直到退出
	OnError        func(ctx context.Context, key K, spec Spec, err error)          // 异常退出时的状态记录回调
}

// Supervisor 周期对账期望运行的长连接集合，为每个工作项维护独占租约、热更新、指数退避与优雅停机。
type Supervisor[K comparable, Spec any] struct {
	opts SupervisorOptions[K, Spec]

	mu      sync.Mutex
	workers map[K]*supervisedWorker[Spec]
	wakeCh  chan struct{}
	wg      sync.WaitGroup
}

type supervisedWorker[Spec any] struct {
	mu           sync.Mutex
	spec         Spec
	cancelWorker context.CancelFunc
	cancelRun    context.CancelFunc
	restartFlag  atomic.Bool
}

// NewSupervisor 构造通用长连接监管器并填充默认时间参数。
func NewSupervisor[K comparable, Spec any](opts SupervisorOptions[K, Spec]) *Supervisor[K, Spec] {
	if opts.LeaseTTL <= 0 {
		opts.LeaseTTL = 45 * time.Second
	}
	if opts.SyncInterval <= 0 {
		opts.SyncInterval = 15 * time.Second
	}
	if opts.AcquireWait <= 0 {
		opts.AcquireWait = 10 * time.Second
	}
	if opts.LostWait <= 0 {
		opts.LostWait = 2 * time.Second
	}
	if opts.InitialBackoff <= 0 {
		opts.InitialBackoff = 2 * time.Second
	}
	if opts.MaxBackoff <= 0 {
		opts.MaxBackoff = time.Minute
	}
	return &Supervisor[K, Spec]{
		opts:    opts,
		workers: map[K]*supervisedWorker[Spec]{},
		wakeCh:  make(chan struct{}, 1),
	}
}

// Wake 非阻塞通知监管器立即执行一次目标集合对账。
func (s *Supervisor[K, Spec]) Wake() {
	select {
	case s.wakeCh <- struct{}{}:
	default:
	}
}

// Restart 优雅中断指定工作项当前运行实例，触发无退避立即重建。
func (s *Supervisor[K, Spec]) Restart(key K) {
	s.mu.Lock()
	w := s.workers[key]
	s.mu.Unlock()
	if w == nil {
		return
	}
	w.restartFlag.Store(true)
	w.mu.Lock()
	cancel := w.cancelRun
	w.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// Run 启动对账主循环，阻塞直到 ctx 取消且全部受管工作项优雅退出。
func (s *Supervisor[K, Spec]) Run(ctx context.Context) error {
	defer s.stopAll()

	if err := s.reconcile(ctx); err != nil && ctx.Err() == nil {
		slog.WarnContext(ctx, "wecom supervisor initial reconcile failed", "error", err)
	}

	ticker := time.NewTicker(s.opts.SyncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.wakeCh:
			if err := s.reconcile(ctx); err != nil && ctx.Err() == nil {
				slog.WarnContext(ctx, "wecom supervisor wake reconcile failed", "error", err)
			}
		case <-ticker.C:
			if err := s.reconcile(ctx); err != nil && ctx.Err() == nil {
				slog.WarnContext(ctx, "wecom supervisor periodic reconcile failed", "error", err)
			}
		}
	}
}

func (s *Supervisor[K, Spec]) reconcile(ctx context.Context) error {
	if s.opts.Load == nil {
		return nil
	}
	desired, err := s.opts.Load(ctx)
	if err != nil {
		return err
	}

	type updateItem struct {
		key  K
		spec Spec
	}
	var updates []updateItem
	var toStop []*supervisedWorker[Spec]

	s.mu.Lock()
	for key, w := range s.workers {
		if _, exists := desired[key]; !exists {
			delete(s.workers, key)
			toStop = append(toStop, w)
		}
	}
	for key, spec := range desired {
		existing, exists := s.workers[key]
		if !exists {
			wCtx, cancelWorker := context.WithCancel(ctx)
			w := &supervisedWorker[Spec]{
				spec:         spec,
				cancelWorker: cancelWorker,
			}
			s.workers[key] = w
			s.wg.Add(1)
			go s.workerLoop(wCtx, key, w)
			continue
		}
		existing.mu.Lock()
		changed := s.opts.Equal == nil || !s.opts.Equal(existing.spec, spec)
		if changed {
			existing.spec = spec
		}
		existing.mu.Unlock()
		if changed && s.opts.OnUpdate != nil {
			updates = append(updates, updateItem{key: key, spec: spec})
		}
	}
	s.mu.Unlock()

	for _, w := range toStop {
		w.cancelWorker()
	}
	for _, u := range updates {
		s.opts.OnUpdate(u.key, u.spec)
	}
	return nil
}

func (s *Supervisor[K, Spec]) workerLoop(ctx context.Context, key K, w *supervisedWorker[Spec]) {
	defer s.wg.Done()
	defer func() {
		s.mu.Lock()
		if s.workers[key] == w {
			delete(s.workers, key)
		}
		s.mu.Unlock()
	}()

	backoff := s.opts.InitialBackoff
	for {
		if ctx.Err() != nil {
			return
		}
		w.mu.Lock()
		spec := w.spec
		w.mu.Unlock()
		w.restartFlag.Store(false)

		runOnce := func(runCtx context.Context) error {
			execCtx, cancelExec := context.WithCancel(runCtx)
			w.mu.Lock()
			w.cancelRun = cancelExec
			w.mu.Unlock()
			defer func() {
				cancelExec()
				w.mu.Lock()
				w.cancelRun = nil
				w.mu.Unlock()
			}()
			ready := func() {
				backoff = s.opts.InitialBackoff
			}
			return s.opts.Run(execCtx, key, spec, ready)
		}

		var err error
		if s.opts.Locker != nil && s.opts.LockName != nil {
			err = s.opts.Locker.Hold(ctx, s.opts.LockName(key), s.opts.LeaseTTL, runOnce)
		} else {
			err = runOnce(ctx)
		}
		if ctx.Err() != nil {
			return
		}

		if errors.Is(err, ErrLockNotAcquired) {
			if !sleepSupervisor(ctx, s.opts.AcquireWait) {
				return
			}
			continue
		}
		if errors.Is(err, ErrLockLost) {
			slog.WarnContext(ctx, "wecom supervised worker lost lease, retrying", "key", key, "error", err)
			if !sleepSupervisor(ctx, s.opts.LostWait) {
				return
			}
			continue
		}
		if errors.Is(err, ErrRestart) || w.restartFlag.Swap(false) {
			backoff = s.opts.InitialBackoff
			continue
		}
		if errors.Is(err, ErrStop) {
			if s.opts.OnError != nil {
				s.opts.OnError(ctx, key, spec, err)
			}
			return
		}
		if err != nil {
			if s.opts.OnError != nil {
				s.opts.OnError(ctx, key, spec, err)
			}
			slog.WarnContext(ctx, "wecom supervised worker exited with error, backing off",
				"key", key, "backoff", backoff, "error", err)
			if !sleepSupervisor(ctx, backoff) {
				return
			}
			backoff = min(backoff*2, s.opts.MaxBackoff)
			continue
		}
		if !sleepSupervisor(ctx, s.opts.InitialBackoff) {
			return
		}
	}
}

func (s *Supervisor[K, Spec]) stopAll() {
	s.mu.Lock()
	workers := make([]*supervisedWorker[Spec], 0, len(s.workers))
	for k, w := range s.workers {
		delete(s.workers, k)
		workers = append(workers, w)
	}
	s.mu.Unlock()
	for _, w := range workers {
		w.cancelWorker()
	}
	s.wg.Wait()
}

func sleepSupervisor(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
