// FileStore 服务包文件（附件）下载。
//
// URL 结构与上游一致：
//   /pypi/web/packages/<h1>/<h2>/<sha256>/<filename>
// 路径里的 <sha256> 就是文件内容的 sha256（bandersnatch 布局），
// 下载完成后用它做完整性闸门：不匹配的文件绝不转正。
//
// 磁盘布局（Root 即 packages/ 数据目录）：
//   packages/<h1>/<h2>/<sha256>/<filename>        转正后的文件（已通过校验）
//   packages/<h1>/<h2>/<sha256>/<filename>.tmp    下载中的临时文件
//   packages/<h1>/<h2>/<sha256>/<filename>.etag   上游 ETag（续传时用于一致性）
//
// 故障策略：
//   - 活跃超时（stall watchdog）：60 秒收不到任何字节才算死，总时长不限
//   - 断点续传：上游支持 Accept-Ranges: bytes，.tmp 残骸 + etag 可续传
//   - blake2b-256 闸门：URL 路径本身就是 warehouse 计算的内容 blake2b
//     （packages/<b[0:2]>/<b[2:4]>/<b[4:]>/<filename>），流式 tee 到客户端
//     的同时落盘 + 累加哈希，完成后与路径比对，不匹配绝不转正
//     （客户端 uv/pip 还会按索引页的 sha256 自行再校验一次，双保险）
//   - 同一文件并发请求用 per-file 锁串行化，后到者等落盘后直接走磁盘
package store

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/blake2b"
)

// FileStore 服务包文件。
type FileStore struct {
	Root  string // 数据目录（如 data/packages）
	Stall time.Duration // 活跃超时：连续 N 秒无字节才算死
	*UpstreamStore
	mu       sync.Mutex
	inflight map[string]*sync.Mutex // per-file 下载锁
}

// NewFileStore 按配置创建附件存储。
func NewFileStore(cfg *Config, ups *UpstreamStore) (*FileStore, error) {
	root := cfg.PackagesDir
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("files: create root %s: %w", root, err)
	}
	return &FileStore{
		Root:          root,
		Stall:         cfg.DownloadStall,
		UpstreamStore: ups,
		inflight:      make(map[string]*sync.Mutex),
	}, nil
}

// ValidatePath 校验 URL 路径段的安全性（防目录穿越）与格式。
//
// PyPI warehouse 的布局（forklift/legacy.py）：
//   packages/<blake2b256[0:2]>/<blake2b256[2:4]>/<blake2b256[4:]>/<filename>
// 即 h1+h2+hash 拼起来正好是文件内容的 blake2b-256（64 位十六进制）——
// URL 本身就是完整性凭据，下载后用它做闸门。
func ValidatePath(h1, h2, hash, filename string) bool {
	isHex := func(s string) bool {
		for _, c := range s {
			if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F') {
				return false
			}
		}
		return true
	}
	return len(h1) == 2 && isHex(h1) &&
		len(h2) == 2 && isHex(h2) &&
		len(hash) == 60 && isHex(hash) &&
		filename != "" && !strings.ContainsAny(filename, "/\\")
}

// ServeFile 处理一个包文件请求：磁盘命中直接服务（含 Range/206），
// 否则从上游流式下载（边转发客户端、边落盘、边算哈希）。
func (s *FileStore) ServeFile(w http.ResponseWriter, r *http.Request, h1, h2, hash, filename string) {
	if !ValidatePath(h1, h2, hash, filename) {
		http.Error(w, "invalid file path", http.StatusBadRequest)
		return
	}
	final := filepath.Join(s.Root, h1, h2, hash, filename)

	// 磁盘命中：完整校验过的文件，交给 ServeContent
	// （免费获得 Range/206、If-Modified-Since/304、Accept-Ranges）
	if fi, err := os.Stat(final); err == nil && fi.Mode().IsRegular() {
		f, err := os.Open(final)
		if err == nil {
			defer f.Close()
			http.ServeContent(w, r, filename, fi.ModTime(), f)
			return
		}
	}

	// 未命中：下载。同一文件并发请求串行化，后到者直接用前者的成果。
	key := filepath.Join(h1, h2, hash, filename)
	unlock := s.lockFor(key)
	defer unlock()

	// 双重检查：等锁期间可能已被其他请求下载完成
	if fi, err := os.Stat(final); err == nil && fi.Mode().IsRegular() {
		f, err := os.Open(final)
		if err == nil {
			defer f.Close()
			http.ServeContent(w, r, filename, fi.ModTime(), f)
			return
		}
	}

	if err := s.download(w, r, final, h1, h2, hash, filename); err != nil {
		log.Printf("files: %s: %v", key, err)
		if errors2IsClientGone(err) {
			return // 客户端自己断了，无需应答
		}
		// 离线未命中 / 全部上游 404：明确告知不存在
		if errors.Is(err, ErrNotFound) {
			http.Error(w, "no such file (offline cache miss)", http.StatusNotFound)
			return
		}
		if w.Header().Get("Content-Length") == "" {
			http.Error(w, "file fetch failed", http.StatusServiceUnavailable)
		}
	}
}

// download 从上游拉文件并流式转发给客户端。
func (s *FileStore) download(w http.ResponseWriter, r *http.Request, final, h1, h2, hash, filename string) error {
	// 离线模式：磁盘没有就不存在，不碰上游
	if s.Offline {
		return ErrNotFound
	}
	if err := os.MkdirAll(filepath.Dir(final), 0o755); err != nil {
		return fmt.Errorf("files: mkdir: %w", err)
	}
	tmp := final + ".tmp"

	// 上游 429/403 冷却复用 UpstreamStore 的机制
	var lastErr error
	for _, base := range s.usableUpstreams() {
		err := s.fetchAndStream(w, r, base, final, tmp, h1, h2, hash, filename)
		if err == nil {
			return nil
		}
		if errors2IsClientGone(err) {
			return err // 客户端断开：停止换上游，留 .tmp 供续传
		}
		lastErr = err
	}
	return lastErr
}

// fetchAndStream 从单个上游拉取并流式分发。返回 nil 表示成功转正。
func (s *FileStore) fetchAndStream(w http.ResponseWriter, r *http.Request, base, final, tmp, h1, h2, hash, filename string) error {
	// ---- 断点续传准备 ----
	var start int64
	etagFile := final + ".etag"
	staleETag, _ := os.ReadFile(etagFile)
	if fi, err := os.Stat(tmp); err == nil {
		start = fi.Size()
	}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	url := fmt.Sprintf("%s/packages/%s/%s/%s/%s", base, h1, h2, hash, filename)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return fmt.Errorf("files: build request: %w", err)
	}
	// 透传客户端 UA（镜像按客户端类型区分待遇）
	if ua := r.Header.Get("User-Agent"); ua != "" {
		req.Header.Set("User-Agent", ua)
	} else {
		req.Header.Set("User-Agent", "pypigin/0.1.0")
	}
	resuming := false
	if start > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", start))
		if len(staleETag) > 0 {
			req.Header.Set("If-None-Match", string(staleETag))
			resuming = true
		}
	}

	resp, err := s.Client.Do(req)
	if err != nil {
		return fmt.Errorf("files: fetch %s: %w", url, err)
	}
	defer resp.Body.Close()

	// [server]->[bfsu] GET https://.../packages/9d/13/.../regex-...tar.gz 200
	Infof("%s %s %s %s",
		Direction("[server]->", "["+UpstreamLabel(base)+"]"),
		req.Method,
		url,
		StatusColor(resp.StatusCode),
	)

	switch {
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusForbidden:
		s.coolDown(base, resp)
		return fmt.Errorf("files: %s: status %s", url, resp.Status)
	case resp.StatusCode == http.StatusNotFound:
		return fmt.Errorf("files: %s: 404", url)
	case resp.StatusCode == http.StatusNotModified && resuming:
		// 文件没变但拿不到缺失部分：去掉条件头重新要全量
		return s.fetchFresh(w, r, base, final, tmp, h1, h2, hash, filename)
	case resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent:
		return fmt.Errorf("files: %s: status %s", url, resp.Status)
	}

	// 206 = 从 .tmp 续传；200 = 全量（覆盖旧 .tmp）
	appending := resp.StatusCode == http.StatusPartialContent && start > 0
	if !appending {
		start = 0
	}

	// ---- 客户端响应头 ----
	// 首字节之前还可以设置头；续传时客户端从头拿（简化：不做客户端 Range 代理）
	ct := mime.TypeByExtension(filepath.Ext(filename))
	if ct == "" {
		ct = "application/octet-stream"
	}
	w.Header().Set("Content-Type", ct)
	if cl := resp.Header.Get("Content-Length"); cl != "" {
		if total, err := strconv.ParseInt(cl, 10, 64); err == nil {
			w.Header().Set("Content-Length", strconv.FormatInt(total, 10))
		}
	}
	w.WriteHeader(http.StatusOK)

	// ---- 落盘 + 哈希 + 流式转发 ----
	flags := os.O_CREATE | os.O_WRONLY
	if appending {
		flags |= os.O_APPEND
	} else {
		flags |= os.O_TRUNC
	}
	f, err := os.OpenFile(tmp, flags, 0o644)
	if err != nil {
		return fmt.Errorf("files: open tmp: %w", err)
	}
	defer f.Close()

	h, _ := blake2b.New256(nil) // 路径哈希算法：warehouse PATH_HASHER = blake2_256
	if appending {
		// 续传时哈希要包含已下载部分
		prev, err := os.Open(tmp)
		if err != nil {
			return fmt.Errorf("files: reopen tmp: %w", err)
		}
		if _, err := io.Copy(h, prev); err != nil {
			prev.Close()
			return fmt.Errorf("files: hash tmp: %w", err)
		}
		prev.Close()
	}

	stall := newStallWatchdog(ctx, cancel, s.Stall)
	defer stall.timer.Stop()

	buf := make([]byte, 64*1024)
	var written int64
	for {
		stall.kick()
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			stall.kick()
			if _, werr := f.Write(buf[:n]); werr != nil {
				return fmt.Errorf("files: write tmp: %w", werr)
			}
			h.Write(buf[:n])
			if _, werr := w.Write(buf[:n]); werr != nil {
				return errClientGone{werr}
			}
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			written += int64(n)
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return fmt.Errorf("files: read upstream: %w", rerr)
		}
	}

	// ---- blake2b-256 闸门：URL 路径即凭据 ----
	got := hex.EncodeToString(h.Sum(nil))
	want := strings.ToLower(h1 + h2 + hash)
	if got != want {
		os.Remove(tmp)
		os.Remove(etagFile)
		return fmt.Errorf("files: blake2b256 mismatch: got %s want %s (file discarded)", got, want)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("files: sync tmp: %w", err)
	}
	f.Close()

	// 上游 ETag 存档（供下次续传一致性判断）
	if et := resp.Header.Get("ETag"); et != "" {
		if err := writeFileAtomic(etagFile, []byte(et)); err != nil {
			return err
		}
	}
	if err := os.Rename(tmp, final); err != nil {
		return fmt.Errorf("files: promote %s: %w", final, err)
	}
	log.Printf("files: stored %s/%s (%d bytes this run, blake2b256 ok)", h1, filename, written)
	return nil
}

// fetchFresh 不带任何条件头重新全量下载（上游 304 但本地只有部分时）。
func (s *FileStore) fetchFresh(w http.ResponseWriter, r *http.Request, base, final, tmp, h1, h2, hash, filename string) error {
	os.Remove(final + ".etag")
	os.Remove(tmp)
	return s.fetchAndStream(w, r, base, final, tmp, h1, h2, hash, filename)
}

// ---- per-file 串行化 ----

func (s *FileStore) lockFor(key string) func() {
	s.mu.Lock()
	mu, ok := s.inflight[key]
	if !ok {
		mu = &sync.Mutex{}
		s.inflight[key] = mu
	}
	s.mu.Unlock()
	mu.Lock()
	return func() {
		mu.Unlock()
		s.mu.Lock()
		if s.inflight[key] == mu {
			delete(s.inflight, key)
		}
		s.mu.Unlock()
	}
}

// ---- 活跃超时看门狗 ----

// stallWatchdog：只要数据在流动就续期；连续 d 无字节则取消上下文。
type stallWatchdog struct {
	d     time.Duration
	timer *time.Timer
}

func newStallWatchdog(ctx context.Context, cancel context.CancelFunc, d time.Duration) *stallWatchdog {
	sw := &stallWatchdog{d: d}
	sw.timer = time.AfterFunc(d, cancel)
	return sw
}

func (sw *stallWatchdog) kick() {
	sw.timer.Reset(sw.d)
}

// errClientGone 表示客户端断开（不是上游故障）。
type errClientGone struct{ err error }

func (e errClientGone) Error() string { return "files: client gone: " + e.err.Error() }

func errors2IsClientGone(err error) bool {
	_, ok := err.(errClientGone)
	return ok
}
