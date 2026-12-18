package aibot

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// FetchedMedia 封装拉取并按需解密后的企微媒体流与基础元数据。
type FetchedMedia struct {
	Body        io.ReadCloser // 媒体内容只读流，调用方负责关闭
	Filename    string        // 文件名
	ContentType string        // MIME 类型
	Size        int64         // 已知字节数，未知时为 UnknownSize
}

// FetchMedia 使用给定的 httpClient 拉取企微媒体并在携带 AESKey 时执行 AES-256-CBC 解密；
// 体积超过 maxBytes 或 MaxDownloadSize 时返回 ErrMediaTooLarge。
func FetchMedia(ctx context.Context, httpClient *http.Client, ref MediaSourceRef, maxBytes int64) (*FetchedMedia, error) {
	if strings.TrimSpace(ref.URL) == "" {
		return nil, ErrMediaUnavailable
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	limit := MaxDownloadSize
	if maxBytes > 0 && maxBytes < limit {
		limit = maxBytes
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ref.URL, nil)
	if err != nil {
		return nil, fmt.Errorf("build wecom media download request: %w", err)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("download wecom media: %w", err)
	}
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone {
		_ = resp.Body.Close()
		return nil, ErrMediaUnavailable
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("wecom media download http %d", resp.StatusCode)
	}
	if resp.ContentLength > limit {
		_ = resp.Body.Close()
		return nil, ErrMediaTooLarge
	}

	// 未加密媒体直接以有界只读流返回；携带 aeskey 时在有界读取后做 AES-256-CBC 解密。
	if strings.TrimSpace(ref.AESKey) == "" {
		size := resp.ContentLength
		if size <= 0 {
			size = UnknownSize
		}
		return &FetchedMedia{
			Body:        &boundedReadCloser{rc: resp.Body, remain: limit},
			Filename:    ref.Filename,
			ContentType: resp.Header.Get("Content-Type"),
			Size:        size,
		}, nil
	}

	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, fmt.Errorf("read encrypted wecom media: %w", err)
	}
	if int64(len(data)) > limit {
		return nil, ErrMediaTooLarge
	}
	plain, err := DecryptAES256CBC(data, ref.AESKey)
	if err != nil {
		return nil, err
	}
	ct := resp.Header.Get("Content-Type")
	if ct == "" || ct == "application/octet-stream" {
		ct = http.DetectContentType(plain)
	}
	return &FetchedMedia{
		Body:        io.NopCloser(bytes.NewReader(plain)),
		Filename:    ref.Filename,
		ContentType: ct,
		Size:        int64(len(plain)),
	}, nil
}

// boundedReadCloser 在流式读取过程中保护内存与磁盘，实际正文超出上限时立即返回 ErrMediaTooLarge。
type boundedReadCloser struct {
	rc     io.ReadCloser
	remain int64
}

// Read 最多读取剩余允许字节数；若底层流仍有数据则返回 ErrMediaTooLarge。
func (b *boundedReadCloser) Read(p []byte) (int, error) {
	if b.remain <= 0 {
		var one [1]byte
		n, err := b.rc.Read(one[:])
		if n > 0 {
			return 0, ErrMediaTooLarge
		}
		return 0, err
	}
	if int64(len(p)) > b.remain {
		p = p[:b.remain]
	}
	n, err := b.rc.Read(p)
	b.remain -= int64(n)
	return n, err
}

// Close 关闭底层响应体。
func (b *boundedReadCloser) Close() error { return b.rc.Close() }
