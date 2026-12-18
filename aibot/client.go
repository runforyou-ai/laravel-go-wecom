package aibot

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
)

// ClientOptions 配置单个企业微信智能机器人长连接客户端的凭据、传输与回调。
type ClientOptions struct {
	BotID           string                                                          // 企业微信智能机器人 BotID
	Secret          string                                                          // 机器人长连接 Secret
	WSURL           string                                                          // WebSocket 接入地址；留空使用 DefaultWSURL
	HTTPClient      *http.Client                                                    // 可选 WebSocket 建链 HTTP 客户端（如带 SSRF 防护、无总超时）
	DialTimeout     time.Duration                                                   // 建链超时，默认 20s
	HeartbeatPeriod time.Duration                                                   // ping 心跳周期，默认 DefaultHeartbeatPeriod
	FrameAckTimeout time.Duration                                                   // 命令写帧与等待回执超时，默认 DefaultFrameAckTimeout
	ReadLimit       int64                                                           // 单帧读取字节上限，默认 DefaultReadLimit
	OnConnected     func(ctx context.Context) error                                 // 完成 aibot_subscribe 鉴权后的就绪回调
	OnMessage       func(ctx context.Context, reqID string, body MsgCallbackBody)   // 收到 aibot_msg_callback 回调
	OnEvent         func(ctx context.Context, reqID string, body EventCallbackBody) // 收到 aibot_event_callback 回调
}

// Client 管理单个企业微信智能机器人的 WebSocket 长连接、并发写序列化、req_id 请求-回执配对与媒体分片上传。
type Client struct {
	opts ClientOptions

	mu             sync.RWMutex
	conn           *websocket.Conn
	writeMu        sync.Mutex
	pending        map[string][]chan Frame
	usedReplyReqMu sync.Mutex
	usedReplyReq   map[string]struct{}
}

// NewClient 构造单个企业微信智能机器人长连接客户端。
func NewClient(opts ClientOptions) *Client {
	if strings.TrimSpace(opts.WSURL) == "" {
		opts.WSURL = DefaultWSURL
	}
	if opts.DialTimeout <= 0 {
		opts.DialTimeout = 20 * time.Second
	}
	if opts.HeartbeatPeriod <= 0 {
		opts.HeartbeatPeriod = DefaultHeartbeatPeriod
	}
	if opts.FrameAckTimeout <= 0 {
		opts.FrameAckTimeout = DefaultFrameAckTimeout
	}
	if opts.ReadLimit <= 0 {
		opts.ReadLimit = DefaultReadLimit
	}
	return &Client{
		opts:    opts,
		pending: map[string][]chan Frame{},
	}
}

// Connected 报告当前客户端是否持有活跃的 WebSocket 连接。
func (c *Client) Connected() bool {
	c.mu.RLock()
	ok := c.conn != nil
	c.mu.RUnlock()
	return ok
}

// setConn 原子更新底层 WebSocket 连接句柄。
func (c *Client) setConn(conn *websocket.Conn) {
	c.mu.Lock()
	c.conn = conn
	c.mu.Unlock()
}

// getConn 并发安全读取底层 WebSocket 连接句柄。
func (c *Client) getConn() *websocket.Conn {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.conn
}

// TryClaimReplyReqID 保证每个入站被动回复 req_id 至多被 CmdRespondMsg 使用一次，其余并发回复改走 CmdSendMsg。
func (c *Client) TryClaimReplyReqID(reqID string) bool {
	if reqID == "" {
		return false
	}
	c.usedReplyReqMu.Lock()
	defer c.usedReplyReqMu.Unlock()
	if c.usedReplyReq == nil {
		c.usedReplyReq = make(map[string]struct{})
	}
	if _, used := c.usedReplyReq[reqID]; used {
		return false
	}
	if len(c.usedReplyReq) >= 1000 {
		clear(c.usedReplyReq)
	}
	c.usedReplyReq[reqID] = struct{}{}
	return true
}

// Run 建立一次完整的 WebSocket 长连接会话：建链、发送 aibot_subscribe 鉴权、触发 OnConnected 回调、
// 维持心跳保活并分发入站消息与事件，直到 ctx 取消、连接断开或服务端踢下线。
func (c *Client) Run(ctx context.Context) error {
	dialCtx, cancelDial := context.WithTimeout(ctx, c.opts.DialTimeout)
	conn, _, err := websocket.Dial(dialCtx, c.opts.WSURL, &websocket.DialOptions{
		HTTPClient: c.opts.HTTPClient,
	})
	cancelDial()
	if err != nil {
		return fmt.Errorf("dial wecom websocket: %w", err)
	}
	conn.SetReadLimit(c.opts.ReadLimit)
	defer func() {
		c.setConn(nil)
		_ = conn.CloseNow()
	}()
	c.setConn(conn)

	serveCtx, cancelServe := context.WithCancel(ctx)
	defer cancelServe()

	readErrCh := make(chan error, 1)
	go func() {
		readErrCh <- c.readLoop(serveCtx, conn)
	}()

	// 1. 发送 aibot_subscribe 鉴权订阅帧。
	resp, err := c.SendAndWait(serveCtx, CmdSubscribe, newReqID(), map[string]any{
		"bot_id": c.opts.BotID,
		"secret": c.opts.Secret,
	})
	if err != nil {
		if IsAuthErrorCode(resp.ErrCode) {
			return &AuthError{ErrCode: resp.ErrCode, ErrMsg: err.Error(), Err: err}
		}
		return err
	}

	// 2. 触发就绪回调（如挂载跨实例总线订阅与记录在线状态）。
	if c.opts.OnConnected != nil {
		if err := c.opts.OnConnected(serveCtx); err != nil {
			return err
		}
	}

	// 3. 心跳保活循环，任一心跳失败或读循环退出即结束本次连接交由上层重连。
	ticker := time.NewTicker(c.opts.HeartbeatPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			_ = conn.Close(websocket.StatusNormalClosure, "shutdown")
			return nil
		case <-serveCtx.Done():
			_ = conn.Close(websocket.StatusNormalClosure, "closed")
			return serveCtx.Err()
		case err := <-readErrCh:
			return err
		case <-ticker.C:
			if _, err := c.SendAndWait(serveCtx, CmdPing, newReqID(), nil); err != nil {
				return fmt.Errorf("wecom heartbeat failed: %w", err)
			}
		}
	}
}

// readLoop 持续读取 WebSocket 帧，按命令回执与推送事件路由分发。
func (c *Client) readLoop(ctx context.Context, conn *websocket.Conn) error {
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return fmt.Errorf("read wecom websocket frame: %w", err)
		}
		var f Frame
		if err := json.Unmarshal(data, &f); err != nil {
			slog.WarnContext(ctx, "ignore invalid wecom json frame", "bot_id", c.opts.BotID, "error", err)
			continue
		}
		if f.Cmd == "" {
			c.ResolveAck(f)
			continue
		}
		switch f.Cmd {
		case CmdMsgCallback:
			var body MsgCallbackBody
			if err := json.Unmarshal(f.Body, &body); err != nil {
				slog.WarnContext(ctx, "decode wecom msg callback", "bot_id", c.opts.BotID, "error", err)
				continue
			}
			if c.opts.OnMessage != nil {
				go c.opts.OnMessage(ctx, f.Headers.ReqID, body)
			}
		case CmdEventCallback:
			var body EventCallbackBody
			if err := json.Unmarshal(f.Body, &body); err != nil {
				slog.WarnContext(ctx, "decode wecom event callback", "bot_id", c.opts.BotID, "error", err)
				continue
			}
			if body.Event.EventType == "disconnected_event" {
				return ErrDisconnectedByServer
			}
			if c.opts.OnEvent != nil {
				go c.opts.OnEvent(ctx, f.Headers.ReqID, body)
			}
		default:
			c.ResolveAck(f)
		}
	}
}

// SendAndWait 向长连接发送一个命令帧并等待同 req_id 的回执帧；回执携带非零 errcode 时返回 *FrameError。
func (c *Client) SendAndWait(ctx context.Context, cmd, reqID string, body any) (Frame, error) {
	conn := c.getConn()
	if conn == nil {
		return Frame{}, ErrNotConnected
	}
	if reqID == "" {
		reqID = newReqID()
	}
	var rawBody json.RawMessage
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return Frame{}, fmt.Errorf("encode wecom frame body: %w", err)
		}
		rawBody = b
	}
	frame := Frame{
		Cmd:     cmd,
		Headers: FrameHeaders{ReqID: reqID},
		Body:    rawBody,
	}
	payload, err := json.Marshal(frame)
	if err != nil {
		return Frame{}, fmt.Errorf("encode wecom frame: %w", err)
	}

	ackCh := make(chan Frame, 1)
	c.mu.Lock()
	if c.pending == nil {
		c.pending = map[string][]chan Frame{}
	}
	c.pending[reqID] = append(c.pending[reqID], ackCh)
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		waiters := c.pending[reqID]
		for i, ch := range waiters {
			if ch == ackCh {
				waiters = append(waiters[:i], waiters[i+1:]...)
				break
			}
		}
		if len(waiters) == 0 {
			delete(c.pending, reqID)
		} else {
			c.pending[reqID] = waiters
		}
		c.mu.Unlock()
	}()

	c.writeMu.Lock()
	writeCtx, cancelWrite := context.WithTimeout(ctx, c.opts.FrameAckTimeout)
	err = conn.Write(writeCtx, websocket.MessageText, payload)
	cancelWrite()
	c.writeMu.Unlock()
	if err != nil {
		return Frame{}, fmt.Errorf("write wecom websocket frame: %w", err)
	}

	waitCtx, cancelWait := context.WithTimeout(ctx, c.opts.FrameAckTimeout)
	defer cancelWait()
	select {
	case resp := <-ackCh:
		if resp.ErrCode != 0 {
			return resp, &FrameError{Cmd: cmd, ErrCode: resp.ErrCode, ErrMsg: resp.ErrMsg}
		}
		return resp, nil
	case <-waitCtx.Done():
		return Frame{}, fmt.Errorf("wait wecom %s ack: %w", cmd, waitCtx.Err())
	}
}

// ResolveAck 按 FIFO 顺序唤醒等待同 req_id 回执的首个请求协程。
func (c *Client) ResolveAck(f Frame) bool {
	if f.Headers.ReqID == "" {
		return false
	}
	c.mu.Lock()
	waiters := c.pending[f.Headers.ReqID]
	var ch chan Frame
	if len(waiters) > 0 {
		ch = waiters[0]
		if len(waiters) == 1 {
			delete(c.pending, f.Headers.ReqID)
		} else {
			c.pending[f.Headers.ReqID] = waiters[1:]
		}
	}
	c.mu.Unlock()
	if ch == nil {
		return false
	}
	select {
	case ch <- f:
	default:
	}
	return true
}

// RespondMarkdown 使用入站 reqID 经 aibot_respond_msg 发送 Markdown 被动回复（finish=true）。
func (c *Client) RespondMarkdown(ctx context.Context, reqID, content string) error {
	_, err := c.SendAndWait(ctx, CmdRespondMsg, reqID, map[string]any{
		"msgtype": "markdown",
		"markdown": map[string]any{
			"content": content,
		},
		"finish": true,
	})
	return err
}

// RespondWelcome 使用 enter_chat 事件的 reqID 经 aibot_respond_welcome_msg 发送文本欢迎语。
func (c *Client) RespondWelcome(ctx context.Context, reqID, content string) error {
	_, err := c.SendAndWait(ctx, CmdRespondWelcome, reqID, map[string]any{
		"msgtype": "text",
		"text":    map[string]string{"content": content},
	})
	return err
}

// SendMarkdown 经 aibot_send_msg 向指定 chatID 主动发送 Markdown 消息，返回本次生成的 reqID。
func (c *Client) SendMarkdown(ctx context.Context, chatID string, chatType int, content string) (string, error) {
	reqID := newReqID()
	_, err := c.SendAndWait(ctx, CmdSendMsg, reqID, map[string]any{
		"chatid":    chatID,
		"chat_type": chatType,
		"msgtype":   "markdown",
		"markdown": map[string]any{
			"content": content,
		},
	})
	if err != nil {
		return "", err
	}
	return reqID, nil
}

// UploadMedia 按企微长连接三步协议（init -> chunk -> finish）流式分片上传媒体文件并返回 media_id。
func (c *Client) UploadMedia(ctx context.Context, mediaType, filename string, size int64, r io.Reader) (string, error) {
	if size <= 0 {
		return "", errors.New("wecom: attachment size must be positive")
	}
	filename = strings.TrimSpace(filename)
	if filename == "" {
		filename = "file"
	}
	totalChunks := int((size + UploadChunkBytes - 1) / UploadChunkBytes)

	initResp, err := c.SendAndWait(ctx, CmdUploadInit, newReqID(), map[string]any{
		"type":         mediaType,
		"filename":     filename,
		"total_size":   size,
		"total_chunks": totalChunks,
	})
	if err != nil {
		return "", fmt.Errorf("wecom upload init: %w", err)
	}
	var initBody struct {
		UploadID string `json:"upload_id"`
	}
	if err := json.Unmarshal(initResp.Body, &initBody); err != nil || initBody.UploadID == "" {
		return "", errors.New("wecom: missing upload_id in init response")
	}

	buf := make([]byte, UploadChunkBytes)
	uploadedChunks := 0
	for idx := 0; ; idx++ {
		n, readErr := io.ReadFull(r, buf)
		if readErr != nil && !errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF) {
			return "", fmt.Errorf("read wecom attachment chunk %d: %w", idx, readErr)
		}
		if n > 0 {
			if _, err := c.SendAndWait(ctx, CmdUploadChunk, newReqID(), map[string]any{
				"upload_id":   initBody.UploadID,
				"chunk_index": idx,
				"base64_data": base64.StdEncoding.EncodeToString(buf[:n]),
			}); err != nil {
				return "", fmt.Errorf("wecom upload chunk %d: %w", idx, err)
			}
			uploadedChunks++
		}
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) || n == 0 {
			break
		}
	}
	if uploadedChunks == 0 {
		return "", errors.New("wecom: attachment content is empty")
	}

	finishResp, err := c.SendAndWait(ctx, CmdUploadFinish, newReqID(), map[string]any{
		"upload_id": initBody.UploadID,
	})
	if err != nil {
		return "", fmt.Errorf("wecom upload finish: %w", err)
	}
	var finishBody struct {
		MediaID string `json:"media_id"`
	}
	if err := json.Unmarshal(finishResp.Body, &finishBody); err != nil || finishBody.MediaID == "" {
		return "", errors.New("wecom: missing media_id in finish response")
	}
	return finishBody.MediaID, nil
}

// SendMedia 经 aibot_send_msg 向指定 chatID 发送已上传完成的媒体消息，返回本次生成的 reqID。
func (c *Client) SendMedia(ctx context.Context, chatID string, chatType int, mediaType, mediaID string) (string, error) {
	reqID := newReqID()
	_, err := c.SendAndWait(ctx, CmdSendMsg, reqID, map[string]any{
		"chatid":    chatID,
		"chat_type": chatType,
		"msgtype":   mediaType,
		mediaType:   map[string]any{"media_id": mediaID},
	})
	if err != nil {
		return "", err
	}
	return reqID, nil
}

// newReqID 生成单个长连接命令帧使用的唯一 req_id。
func newReqID() string {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.NewString()
	}
	return id.String()
}
