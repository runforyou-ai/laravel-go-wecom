package aibot

import (
	"errors"
	"fmt"
)

var (
	// ErrNotConnected 表示企业微信机器人 WebSocket 长连接当前未在线。
	ErrNotConnected = errors.New("wecom: bot websocket not connected")
	// ErrMediaTooLarge 表示企业微信媒体体积超出允许上限。
	ErrMediaTooLarge = errors.New("wecom: media too large")
	// ErrMediaUnavailable 表示企业微信媒体地址无效或已过期无法拉取。
	ErrMediaUnavailable = errors.New("wecom: media unavailable")
	// ErrDisconnectedByServer 表示服务端推送了 disconnected_event 通知（新连接踢下线）。
	ErrDisconnectedByServer = errors.New("wecom: server requested disconnect (new connection replaced)")
	// ErrInvalidWSURL 表示 WebSocket 接入地址格式不合法。
	ErrInvalidWSURL = errors.New("wecom: invalid websocket url")
)

// FrameError 表示企微长连接回执帧携带非零 errcode 的协议错误。
type FrameError struct {
	Cmd     string // 命令名
	ErrCode int    // 企微返回的错误码
	ErrMsg  string // 企微返回的错误描述
}

// Error 返回格式化后的协议错误描述。
func (e *FrameError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("wecom %s error %d: %s", e.Cmd, e.ErrCode, e.ErrMsg)
}

// AuthError 表示 BotID 或 Secret 鉴权失败等不可恢复凭据错误，应停止自动重连并等待人工更新凭据。
type AuthError struct {
	ErrCode int    // 企微返回的鉴权错误码（可选）
	ErrMsg  string // 错误描述
	Err     error  // 底层错误（可选）
}

// Error 返回格式化后的鉴权错误描述。
func (e *AuthError) Error() string {
	if e == nil {
		return ""
	}
	if e.ErrMsg != "" {
		return e.ErrMsg
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	return fmt.Sprintf("wecom auth error %d", e.ErrCode)
}

// Unwrap 返回底层错误。
func (e *AuthError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// IsAuthErrorCode 判断企微订阅回执错误码是否属于不可恢复的凭据或权限错误。
func IsAuthErrorCode(errCode int) bool {
	switch errCode {
	case 40001, 40013, 40014, 41001, 42001, 48002, 60011, 84001:
		return true
	default:
		return false
	}
}

// IsAuthError 报告错误链中是否包含不可恢复的企微鉴权错误。
func IsAuthError(err error) bool {
	var ae *AuthError
	return errors.As(err, &ae)
}
