// Package aibot 提供零框架依赖的企业微信智能机器人 WebSocket 长连接协议客户端、
// 协议帧定义、三步分片上传、AES-256-CBC 加密媒体拉取解密与群 @ 提及格式化工具。
package aibot

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode/utf16"
)

const (
	// DefaultWSURL 是企业微信智能机器人官方 WebSocket 长连接入口。
	DefaultWSURL = "wss://openws.work.weixin.qq.com"
	// MaxDownloadSize 是企业微信机器人媒体下载单文件最大体积（20 MiB）。
	MaxDownloadSize int64 = 20 << 20
	// UnknownSize 表示流式响应尚未提供确切文件长度。
	UnknownSize int64 = -1
	// ReplyWindow 是入站 req_id 允许使用 aibot_respond_msg 被动回复的有效窗口。
	ReplyWindow = 23 * time.Hour
	// DefaultHeartbeatPeriod 是 WebSocket 长连接心跳 ping 周期。
	DefaultHeartbeatPeriod = 30 * time.Second
	// DefaultFrameAckTimeout 是单个协议命令帧的写入与回执超时。
	DefaultFrameAckTimeout = 15 * time.Second
	// DefaultReadLimit 是单个 WebSocket 帧的最大允许读取字节数（4 MiB）。
	DefaultReadLimit int64 = 4 << 20
	// UploadChunkBytes 是企微长连接三步分片上传的单分片原始字节数（512 KiB）。
	UploadChunkBytes = 512 * 1024
)

// 企业微信智能机器人 WebSocket 长连接协议命令常量。
const (
	CmdSubscribe      = "aibot_subscribe"
	CmdPing           = "ping"
	CmdMsgCallback    = "aibot_msg_callback"
	CmdEventCallback  = "aibot_event_callback"
	CmdRespondMsg     = "aibot_respond_msg"
	CmdRespondWelcome = "aibot_respond_welcome_msg"
	CmdSendMsg        = "aibot_send_msg"
	CmdUploadInit     = "aibot_upload_media_init"
	CmdUploadChunk    = "aibot_upload_media_chunk"
	CmdUploadFinish   = "aibot_upload_media_finish"
)

// 企微主动发送目标会话类型常量。
const (
	ChatTypeSingle = 1 // 1:1 单聊
	ChatTypeGroup  = 2 // 群聊
)

// Frame 是企业微信智能机器人长连接收发的统一 JSON 帧。
type Frame struct {
	Cmd     string          `json:"cmd,omitempty"`
	Headers FrameHeaders    `json:"headers"`
	Body    json.RawMessage `json:"body,omitempty"`
	ErrCode int             `json:"errcode,omitempty"`
	ErrMsg  string          `json:"errmsg,omitempty"`
}

// FrameHeaders 是长连接帧的协议头，req_id 用于请求-回执配对与被动回复关联。
type FrameHeaders struct {
	ReqID string `json:"req_id"`
}

// MsgCallbackBody 是 aibot_msg_callback 推送的入站消息体。
type MsgCallbackBody struct {
	MsgID    string        `json:"msgid"`
	AIBotID  string        `json:"aibotid"`
	ChatID   string        `json:"chatid"`
	ChatName string        `json:"chatname"`
	ChatType string        `json:"chattype"` // "single" 或 "group"
	From     MsgSender     `json:"from"`
	MsgType  string        `json:"msgtype"` // "text"、"image"、"voice"、"file"、"video"、"mixed"
	Text     *TextPayload  `json:"text,omitempty"`
	Image    *MediaPayload `json:"image,omitempty"`
	Voice    *VoicePayload `json:"voice,omitempty"`
	File     *MediaPayload `json:"file,omitempty"`
	Video    *MediaPayload `json:"video,omitempty"`
	Mixed    *MixedPayload `json:"mixed,omitempty"`
	Quote    *QuotePayload `json:"quote,omitempty"`
}

// MsgSender 是企微消息发送人信息。
type MsgSender struct {
	UserID string `json:"userid"`
	Name   string `json:"name,omitempty"`
}

// TextPayload 是纯文本消息体。
type TextPayload struct {
	Content string `json:"content"`
}

// MediaPayload 是图片、文件、视频媒体消息体。
type MediaPayload struct {
	URL      string `json:"url"`
	AESKey   string `json:"aeskey,omitempty"`
	FileName string `json:"filename,omitempty"`
	FileSize int64  `json:"filesize,omitempty"`
}

// VoicePayload 是语音消息体（可含转写文本与音频地址）。
type VoicePayload struct {
	Content string `json:"content,omitempty"`
	URL     string `json:"url,omitempty"`
	AESKey  string `json:"aeskey,omitempty"`
}

// MixedPayload 是图文混排消息体。
type MixedPayload struct {
	MsgItem []MixedItem `json:"msg_item"`
}

// MixedItem 是图文混排中的单项。
type MixedItem struct {
	MsgType string        `json:"msgtype"`
	Text    *TextPayload  `json:"text,omitempty"`
	Image   *MediaPayload `json:"image,omitempty"`
}

// QuotePayload 是入站消息附带的引用消息信息。
type QuotePayload struct {
	MsgID   string       `json:"msgid,omitempty"`
	MsgType string       `json:"msgtype,omitempty"`
	Text    *TextPayload `json:"text,omitempty"`
}

// EventCallbackBody 是 aibot_event_callback 推送的事件体。
type EventCallbackBody struct {
	MsgID      string       `json:"msgid"`
	CreateTime int64        `json:"create_time"`
	AIBotID    string       `json:"aibotid"`
	ChatID     string       `json:"chatid"`
	ChatType   string       `json:"chattype"`
	From       MsgSender    `json:"from"`
	Event      EventPayload `json:"event"`
}

// EventPayload 描述事件类型，例如 enter_chat、disconnected_event。
type EventPayload struct {
	EventType string `json:"eventtype"`
}

// MediaSourceRef 序列化后可用于异步拉取与解密企微媒体。
type MediaSourceRef struct {
	URL      string `json:"url"`
	AESKey   string `json:"aeskey,omitempty"`
	Filename string `json:"filename,omitempty"`
}

// Mention 描述群消息回复中的一条结构化 @ 提及。
type Mention struct {
	ExternalID string // 企微成员 userid
	Offset     int    // 在正文中的 UTF-16 起始偏移
	Length     int    // 在正文中的 UTF-16 长度；<=0 时拼接在正文开头
}

// EncodeMediaSourceRef 将 MediaSourceRef 编码为 JSON 字符串。
func EncodeMediaSourceRef(ref MediaSourceRef) string {
	raw, _ := json.Marshal(ref)
	return string(raw)
}

// DecodeMediaSourceRef 解码 MediaSourceRef 并校验媒体地址非空。
func DecodeMediaSourceRef(raw string) (MediaSourceRef, error) {
	var ref MediaSourceRef
	if err := json.Unmarshal([]byte(raw), &ref); err != nil {
		return MediaSourceRef{}, fmt.Errorf("decode wecom media source ref: %w", err)
	}
	if strings.TrimSpace(ref.URL) == "" {
		return MediaSourceRef{}, ErrMediaUnavailable
	}
	return ref, nil
}

// ValidateWSURL 校验自定义 WebSocket 接入地址是否为合法的 wss:// 或 ws:// URL。
func ValidateWSURL(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	u, err := url.Parse(trimmed)
	if err != nil || (u.Scheme != "wss" && u.Scheme != "ws") || u.Host == "" {
		return fmt.Errorf("%w: %q", ErrInvalidWSURL, trimmed)
	}
	return nil
}

// MediaTypeForKind 将通用附件类型（image/video/audio/file）映射为企微媒体上传类型。
func MediaTypeForKind(kind string) string {
	switch kind {
	case "image":
		return "image"
	case "video":
		return "video"
	case "audio":
		return "voice"
	default:
		return "file"
	}
}

// ExtractFreshReplyReqID 从回复上下文 map 中提取仍处于 ReplyWindow 内的入站 req_id。
func ExtractFreshReplyReqID(replyCtx map[string]any, now time.Time) string {
	if len(replyCtx) == 0 {
		return ""
	}
	reqID, _ := replyCtx["req_id"].(string)
	reqID = strings.TrimSpace(reqID)
	if reqID == "" {
		return ""
	}
	if rawAt, _ := replyCtx["received_at"].(string); rawAt != "" {
		if ts, err := time.Parse(time.RFC3339Nano, rawAt); err == nil {
			if now.IsZero() {
				now = time.Now()
			}
			if now.Sub(ts) > ReplyWindow {
				return ""
			}
		}
	}
	return reqID
}

// FormatGroupMentions 将群回复中的结构化 @ 提及转换为企微 <@userid> 标签：
// 已内嵌偏移的按 UTF-16 范围原地替换，未内嵌且正文缺少该标记的拼接到正文开头。
func FormatGroupMentions(text string, mentions []Mention) string {
	if len(mentions) == 0 {
		return text
	}
	type replacement struct {
		start int
		end   int
		token string
	}
	var prefix []string
	var reps []replacement
	for _, m := range mentions {
		uid := strings.TrimSpace(m.ExternalID)
		if uid == "" {
			continue
		}
		token := fmt.Sprintf("<@%s>", uid)
		if m.Length > 0 {
			if sb, eb, ok := UTF16ByteSpan(text, m.Offset, m.Length); ok {
				reps = append(reps, replacement{start: sb, end: eb, token: token})
				continue
			}
		}
		if strings.Contains(text, token) {
			continue
		}
		prefix = append(prefix, token)
	}
	if len(reps) > 0 {
		slices.SortFunc(reps, func(a, b replacement) int {
			return a.start - b.start
		})
		var b strings.Builder
		cursor := 0
		for _, r := range reps {
			if r.start < cursor {
				continue
			}
			b.WriteString(text[cursor:r.start])
			b.WriteString(r.token)
			cursor = r.end
		}
		b.WriteString(text[cursor:])
		text = b.String()
	}
	if len(prefix) == 0 {
		return text
	}
	if strings.TrimSpace(text) == "" {
		return strings.Join(prefix, " ")
	}
	return strings.Join(prefix, " ") + " " + text
}

// UTF16ByteSpan 将 UTF-16 偏移与长度换算为字符串 s 的起止字节下标。
func UTF16ByteSpan(s string, offset, length int) (int, int, bool) {
	if offset < 0 || length <= 0 {
		return 0, 0, false
	}
	targetEnd := offset + length
	u16Pos := 0
	startByte, endByte := -1, -1
	for i, r := range s {
		if u16Pos == offset && startByte < 0 {
			startByte = i
		}
		u16Pos += utf16.RuneLen(r)
		if u16Pos == targetEnd && startByte >= 0 {
			endByte = i + len(string(r))
			break
		}
		if u16Pos > targetEnd {
			return 0, 0, false
		}
	}
	if startByte < 0 || endByte < 0 {
		return 0, 0, false
	}
	return startByte, endByte, true
}

// DecryptAES256CBC 使用企微下发的 Base64 编码 32 字节 AESKey 对媒体密文执行 AES-256-CBC + PKCS#7 解密（IV 取密钥前 16 字节）。
func DecryptAES256CBC(ciphertext []byte, aesKeyB64 string) ([]byte, error) {
	keyStr := strings.TrimSpace(aesKeyB64)
	if mod := len(keyStr) % 4; mod != 0 {
		keyStr += strings.Repeat("=", 4-mod)
	}
	key, err := base64.StdEncoding.DecodeString(keyStr)
	if err != nil {
		key, err = base64.RawStdEncoding.DecodeString(strings.TrimRight(strings.TrimSpace(aesKeyB64), "="))
		if err != nil {
			return nil, fmt.Errorf("decode wecom aeskey: %w", err)
		}
	}
	if len(key) != 32 {
		return nil, fmt.Errorf("wecom: invalid aeskey length %d", len(key))
	}
	if len(ciphertext) == 0 || len(ciphertext)%aes.BlockSize != 0 {
		return nil, errors.New("wecom: invalid encrypted media length")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("init wecom aes cipher: %w", err)
	}
	plain := make([]byte, len(ciphertext))
	cipher.NewCBCDecrypter(block, key[:aes.BlockSize]).CryptBlocks(plain, ciphertext)

	// 校验并移除 PKCS#7 填充（兼容企微 32 字节块填充）。
	pad := int(plain[len(plain)-1])
	if pad <= 0 || pad > 32 || pad > len(plain) {
		return nil, errors.New("wecom: invalid pkcs7 padding")
	}
	for i := len(plain) - pad; i < len(plain); i++ {
		if int(plain[i]) != pad {
			return nil, errors.New("wecom: corrupted pkcs7 padding")
		}
	}
	return plain[:len(plain)-pad], nil
}
