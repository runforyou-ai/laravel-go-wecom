package aibot

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func encryptAES256CBCTest(t *testing.T, plain, key []byte) []byte {
	t.Helper()
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatalf("aes.NewCipher: %v", err)
	}
	padLen := 32 - (len(plain) % 32)
	padded := append(append([]byte(nil), plain...), bytes.Repeat([]byte{byte(padLen)}, padLen)...)
	out := make([]byte, len(padded))
	cipher.NewCBCEncrypter(block, key[:aes.BlockSize]).CryptBlocks(out, padded)
	return out
}

func TestClientLifecycleUploadAndAuthError(t *testing.T) {
	t.Parallel()

	var (
		mu       sync.Mutex
		frames   []Frame
		srvConn  *websocket.Conn
		readySrv = make(chan struct{}, 2)
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		conn.SetReadLimit(4 << 20)

		mu.Lock()
		srvConn = conn
		mu.Unlock()

		for {
			_, data, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			var f Frame
			if err := json.Unmarshal(data, &f); err != nil {
				return
			}
			mu.Lock()
			frames = append(frames, f)
			mu.Unlock()

			ack := Frame{Headers: FrameHeaders{ReqID: f.Headers.ReqID}}
			switch f.Cmd {
			case CmdSubscribe:
				var body struct {
					BotID  string `json:"bot_id"`
					Secret string `json:"secret"`
				}
				_ = json.Unmarshal(f.Body, &body)
				if body.Secret != "valid-secret" {
					ack.ErrCode = 40001
					ack.ErrMsg = "invalid secret"
				} else {
					select {
					case readySrv <- struct{}{}:
					default:
					}
				}
			case CmdUploadInit:
				ack.Body = json.RawMessage(`{"upload_id":"up-1"}`)
			case CmdUploadFinish:
				ack.Body = json.RawMessage(`{"media_id":"media-99"}`)
			}
			raw, _ := json.Marshal(ack)
			_ = conn.Write(r.Context(), websocket.MessageText, raw)
		}
	}))
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	// 1. 错误 Secret 应返回 AuthError
	badClient := NewClient(ClientOptions{
		BotID:      "bot-1",
		Secret:     "wrong-secret",
		WSURL:      wsURL,
		HTTPClient: srv.Client(),
	})
	if err := badClient.Run(context.Background()); !IsAuthError(err) {
		t.Fatalf("expected AuthError, got %v", err)
	}

	// 2. 正常连接、收发消息、分片上传、disconnected_event 退出
	msgCh := make(chan MsgCallbackBody, 1)
	connectedCh := make(chan struct{}, 1)
	cli := NewClient(ClientOptions{
		BotID:           "bot-1",
		Secret:          "valid-secret",
		WSURL:           wsURL,
		HTTPClient:      srv.Client(),
		HeartbeatPeriod: time.Hour,
		OnConnected: func(_ context.Context) error {
			connectedCh <- struct{}{}
			return nil
		},
		OnMessage: func(_ context.Context, _ string, body MsgCallbackBody) {
			msgCh <- body
		},
	})

	runErrCh := make(chan error, 1)
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { runErrCh <- cli.Run(runCtx) }()

	select {
	case <-connectedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for OnConnected")
	}

	if err := cli.RespondWelcome(runCtx, "req-welcome", "欢迎"); err != nil {
		t.Fatalf("RespondWelcome: %v", err)
	}
	if _, err := cli.SendMarkdown(runCtx, "u-1", ChatTypeSingle, "**hi**"); err != nil {
		t.Fatalf("SendMarkdown: %v", err)
	}

	// 校验 2 分片上传
	payload := bytes.Repeat([]byte("x"), UploadChunkBytes+128)
	mediaID, err := cli.UploadMedia(runCtx, "file", "report.pdf", int64(len(payload)), bytes.NewReader(payload))
	if err != nil || mediaID != "media-99" {
		t.Fatalf("UploadMedia got (%q, %v)", mediaID, err)
	}
	if _, err := cli.SendMedia(runCtx, "u-1", ChatTypeSingle, "file", mediaID); err != nil {
		t.Fatalf("SendMedia: %v", err)
	}

	// 服务端下发入站消息
	mu.Lock()
	c := srvConn
	mu.Unlock()
	inBody, _ := json.Marshal(MsgCallbackBody{
		MsgID:    "m-1",
		ChatType: "single",
		From:     MsgSender{UserID: "alice"},
		MsgType:  "text",
		Text:     &TextPayload{Content: "你好"},
	})
	inRaw, _ := json.Marshal(Frame{Cmd: CmdMsgCallback, Headers: FrameHeaders{ReqID: "req-in-1"}, Body: inBody})
	_ = c.Write(runCtx, websocket.MessageText, inRaw)

	select {
	case got := <-msgCh:
		if got.MsgID != "m-1" || got.Text == nil || got.Text.Content != "你好" {
			t.Fatalf("unexpected inbound message: %+v", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for inbound message")
	}

	// 服务端下发 disconnected_event 应返回 ErrDisconnectedByServer
	evBody, _ := json.Marshal(EventCallbackBody{Event: EventPayload{EventType: "disconnected_event"}})
	evRaw, _ := json.Marshal(Frame{Cmd: CmdEventCallback, Headers: FrameHeaders{ReqID: "req-disc"}, Body: evBody})
	_ = c.Write(runCtx, websocket.MessageText, evRaw)

	select {
	case err := <-runErrCh:
		if !errors.Is(err, ErrDisconnectedByServer) {
			t.Fatalf("expected ErrDisconnectedByServer, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for disconnect exit")
	}

	mu.Lock()
	chunkCount := 0
	for _, f := range frames {
		if f.Cmd == CmdUploadChunk {
			chunkCount++
		}
	}
	mu.Unlock()
	if chunkCount != 2 {
		t.Fatalf("expected 2 upload chunks, got %d", chunkCount)
	}
}

func TestFetchMediaEncryptedAndBounded(t *testing.T) {
	t.Parallel()

	aesKey := bytes.Repeat([]byte("k"), 32)
	aesKeyB64 := base64.StdEncoding.EncodeToString(aesKey)
	plain := []byte("hello encrypted wecom media")
	cipherBytes := encryptAES256CBCTest(t, plain, aesKey)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/enc":
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(cipherBytes)
		case "/plain":
			flusher, _ := w.(http.Flusher)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(bytes.Repeat([]byte("a"), 64))
			if flusher != nil {
				flusher.Flush()
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	encMedia, err := FetchMedia(ctx, srv.Client(), MediaSourceRef{
		URL:      srv.URL + "/enc",
		AESKey:   aesKeyB64,
		Filename: "note.txt",
	}, 4096)
	if err != nil {
		t.Fatalf("FetchMedia encrypted: %v", err)
	}
	got, err := io.ReadAll(encMedia.Body)
	_ = encMedia.Body.Close()
	if err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("decrypted content mismatch: got=%q err=%v", string(got), err)
	}

	plainMedia, err := FetchMedia(ctx, srv.Client(), MediaSourceRef{
		URL:      srv.URL + "/plain",
		Filename: "big.bin",
	}, 16)
	if err != nil {
		t.Fatalf("FetchMedia plain open: %v", err)
	}
	_, readErr := io.ReadAll(plainMedia.Body)
	_ = plainMedia.Body.Close()
	if !errors.Is(readErr, ErrMediaTooLarge) {
		t.Fatalf("expected ErrMediaTooLarge, got %v", readErr)
	}

	if _, err := FetchMedia(ctx, srv.Client(), MediaSourceRef{URL: srv.URL + "/404"}, 1024); !errors.Is(err, ErrMediaUnavailable) {
		t.Fatalf("expected ErrMediaUnavailable, got %v", err)
	}
}

func TestFormatGroupMentionsAndReplyClaim(t *testing.T) {
	t.Parallel()

	out := FormatGroupMentions("Hi @Alice 请处理", []Mention{
		{ExternalID: "u_alice", Offset: 3, Length: 6},
		{ExternalID: "u_bob"},
	})
	if out != "<@u_bob> Hi <@u_alice> 请处理" {
		t.Fatalf("FormatGroupMentions = %q", out)
	}

	cli := NewClient(ClientOptions{})
	if !cli.TryClaimReplyReqID("req-1") {
		t.Fatal("first claim should succeed")
	}
	if cli.TryClaimReplyReqID("req-1") {
		t.Fatal("second claim for same req_id should fail")
	}
}
