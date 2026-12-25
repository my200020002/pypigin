// FileStore 服务包文件（附件）下载。
//
// URL 结构与上游一致：
//   /pypi/web/packages/<h1>/<h2>/<blake2b256>/<filename>
// h1+h2+hash 拼起来正好是文件内容的 blake2b-256（warehouse PATH_HASHER），
// URL 本身就是完整性凭据，下载完成后用它做闸门：不匹配的文件绝不转正。
//
// 磁盘布局（Root 即 packages/ 数据目录）：
//   packages/<h1>/<h2>/<hash>/<filename>        转正后的文件（已通过校验）
//   packages/<h1>/<h2>/<hash>/<filename>.tmp    下载中的临时文件
//   packages/<h1>/<h2>/<hash>/<filename>.etag   上游 ETag（续传时用于一致性）
//
// 两条服务路径：
//   - 磁盘命中 → http.ServeContent（免费获得 Range/206、304、Accept-Ranges）
//   - 未命中   → 从上游拉取落盘，两种模式：
//       a) 客户端没带 Range 且本地无 .tmp 残骸：边下边转发（200 全量流）
//       b) 否则（客户端带 Range 的元数据探测 / 本地有 .tmp 要续传）：
//          先完整落盘（下载与客户端连接解耦），再由 ServeContent 精确应答。
//          原因：uv 解析依赖时会发 Range 只读 wheel 末尾的 zip 目录，
//          回 200 全量流会被它按偏移解析 → "Failed to read from zip file"；
//          续传时若把"剩余字节"当 200 全量发给客户端，会得到截断文件。
//
// 故障策略：
//   - 活跃超时（stall watchdog）：60 秒收不到任何字节才算死，总时长不限
//   - 断点续传：上游支持 Accept-Ranges: bytes，.tmp 残骸 + etag 可续传
//   - blake2b-256 闸门：不匹配绝不转正（客户端 uv/pip 还会按索引页
//     的 sha256 自行再校验一次，双保险）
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
	Root  string        // 数据目录（如 data/packages）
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

// ServeFile 处理一个包文件请求。
func (s *FileStore) ServeFile(w http.ResponseWriter, r *http.Request, h1, h2, hash, filename string) {
	if !ValidatePath(h1, h2, hash, filename) {
		http.Error(w, "invalid file path", http.StatusBadRequest)
		return
	}
	final := filepath.Join(s.Root, h1, h2, hash, filename)

	// 磁盘命中：完整校验过的文件，交给 ServeContent
	// （免费获得 Range/206、If-Modified-Since/304、Accept-Ranges）
	if s.serveFromDisk(w, r, final, filename) {
		return
	}

	// 未命中：下载。同一文件并发请求串行化，后到者直接用前者的成果。
	key := filepath.Join(h1, h2, hash, filename)
	unlock := s.lockFor(key)
	defer unlock()

	// 双重检查：等锁期间可能已被其他请求下载完成
	if s.serveFromDisk(w, r, final, filename) {
		return
	}

	// 客户端带 Range（uv 元数据探测）→ 直接把 Range 透传上游（206 直通，
	// 不落盘）：探测的是哪个平台的 wheel 就只拿那几 KB，避免把 mac/linux
	// 的 wheel 整个拉进缓存。真实安装走完整 GET 才会触发下载+校验+落盘。
	// 磁盘已有文件时上面已经用 ServeContent 从本地切区间了。
	if r.Header.Get("Range") != "" {
		s.proxyRange(w, r, h1, h2, hash, filename)
		return
	}

	streamed, err := s.download(r.Context(), w, r.Header.Get("User-Agent"), final, h1, h2, hash, filename)
	if err != nil {
		log.Printf("files: %s: %v", key, err)
		if errors2IsClientGone(err) {
			return // 客户端自己断了，无需应答
		}
		if errors.Is(err, ErrNotFound) {
			http.Error(w, "no such file (offline cache miss)", http.StatusNotFound)
			return
		}
		if !streamed && w.Header().Get("Content-Length") == "" {
			http.Error(w, "file fetch failed", http.StatusServiceUnavailable)
		}
		return
	}

	// 未边下边发（Range 请求 / 续传降级）的场景：现在磁盘上有完整文件了
	if !streamed {
		if !s.serveFromDisk(w, r, final, filename) {
			http.Error(w, "file fetch failed", http.StatusServiceUnavailable)
		}
	}
}

// serveFromDisk 磁盘命中时用 ServeContent 应答（支持客户端 Range/304）。
// 返回是否命中。
func (s *FileStore) serveFromDisk(w http.ResponseWriter, r *http.Request, final, filename string) bool {
	fi, err := os.Stat(final)
	if err != nil || !fi.Mode().IsRegular() {
		return false
	}
	f, err := os.Open(final)
	if err != nil {
		return false
	}
	defer f.Close()
	http.ServeContent(w, r, filename, fi.ModTime(), f)
	return true
}

// proxyRange 把客户端的 Range 请求原样透传给上游，206 直通客户端。
// 用于 uv/pip 的元数据探测（只读 wheel 末尾几 KB）：
//   - 不落盘：探测的目标可能是 mac/linux wheel，缓存它们毫无价值
//   - 不校验哈希：只有片段，闸门无从谈起；完整性由后续完整 GET 的
//     blake2b 闸门 + 客户端对 sha256 的校验兜底
//   - 磁盘命中时不会走到这里（ServeFile 已用 ServeContent 本地切区间）
func (s *FileStore) proxyRange(w http.ResponseWriter, r *http.Request, h1, h2, hash, filename string) {
	if s.Offline {
		http.Error(w, "no such file (offline cache miss)", http.StatusNotFound)
		return
	}
	clientRange := r.Header.Get("Range")

	var lastErr error
	for _, base := range s.usableUpstreams() {
		url := fmt.Sprintf("%s/packages/%s/%s/%s/%s", base, h1, h2, hash, filename)
		req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, url, nil)
		if err != nil {
			lastErr = fmt.Errorf("files: build request: %w", err)
			continue
		}
		if ua := r.Header.Get("User-Agent"); ua != "" {
			req.Header.Set("User-Agent", ua)
		} else {
			req.Header.Set("User-Agent", "pypigin/0.1.0")
		}
		req.Header.Set("Range", clientRange)

		resp, err := s.Client.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("files: fetch %s: %w", url, err)
			continue
		}

		Infof("%s %s %s %s",
			Direction("[server]->", "["+UpstreamLabel(base)+"]"),
			req.Method,
			url,
			StatusColor(resp.StatusCode),
		)

		switch {
		case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusForbidden:
			s.coolDown(base, resp)
			resp.Body.Close()
			lastErr = fmt.Errorf("files: %s: status %s", url, resp.Status)
			continue
		case resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK:
			resp.Body.Close()
			lastErr = fmt.Errorf("files: %s: status %s", url, resp.Status)
			continue
		}

		// 头透传（Content-Range/Content-Length/Content-Type/ETag 都来自上游）
		for _, k := range []string{"Content-Range", "Content-Length", "Content-Type", "ETag", "Accept-Ranges"} {
			if v := resp.Header.Get(k); v != "" {
				w.Header().Set(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		buf := make([]byte, 32*1024)
		for {
			n, rerr := resp.Body.Read(buf)
			if n > 0 {
				if _, werr := w.Write(buf[:n]); werr != nil {
					resp.Body.Close()
					return // 客户端断开（探测读完就跑是常态）
				}
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
			}
			if rerr != nil {
				break
			}
		}
		resp.Body.Close()
		return
	}

	if lastErr != nil {
		log.Printf("files: proxyRange %s: %v", filename, lastErr)
	}
	http.Error(w, "file range fetch failed", http.StatusServiceUnavailable)
}

// download 遍历上游拉取文件。返回 streamed 表示客户端是否已收到完整 200 响应体。
func (s *FileStore) download(ctx context.Context, w http.ResponseWriter, ua, final, h1, h2, hash, filename string) (streamed bool, err error) {
	// 离线模式：磁盘没有就不存在，不碰上游
	if s.Offline {
		return false, ErrNotFound
	}
	if err := os.MkdirAll(filepath.Dir(final), 0o755); err != nil {
		return false, fmt.Errorf("files: mkdir: %w", err)
	}
	tmp := final + ".tmp"

	// 上游 429/403 冷却复用 UpstreamStore 的机制
	var lastErr error
	for _, base := range s.usableUpstreams() {
		streamed, err := s.fetchAndStream(ctx, w, ua, base, final, tmp, h1, h2, hash, filename)
		if err == nil {
			return streamed, nil
		}
		if errors2IsClientGone(err) {
			return false, err // 客户端断开：停止换上游，留 .tmp 供续传
		}
		lastErr = err
	}
	return false, lastErr
}

// fetchAndStream 从单个上游拉取。
// w 为 nil 或续传场景时不向客户端写任何字节（纯落盘，完成后由调用方走磁盘）。
// 返回 streamed：客户端是否已收到完整 200 响应体。
func (s *FileStore) fetchAndStream(ctx context.Context, w http.ResponseWriter, ua, base, final, tmp, h1, h2, hash, filename string) (streamed bool, err error) {
	// ---- 断点续传准备 ----
	var start int64
	etagFile := final + ".etag"
	staleETag, _ := os.ReadFile(etagFile)
	if fi, err := os.Stat(tmp); err == nil {
		start = fi.Size()
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	url := fmt.Sprintf("%s/packages/%s/%s/%s/%s", base, h1, h2, hash, filename)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false, fmt.Errorf("files: build request: %w", err)
	}
	// 透传客户端 UA（镜像按客户端类型区分待遇）
	if ua != "" {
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
		return false, fmt.Errorf("files: fetch %s: %w", url, err)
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
		return false, fmt.Errorf("files: %s: status %s", url, resp.Status)
	case resp.StatusCode == http.StatusNotFound:
		return false, fmt.Errorf("files: %s: 404", url)
	case resp.StatusCode == http.StatusNotModified && resuming:
		// ETag 匹配（文件没变），但 nginx 等 RFC 实现对条件请求直接回 304
		// 而无视 Range，拿不到缺失部分。文件未变说明 .tmp 仍可信——
		// 去掉 If-None-Match、保留 Range 重试一次（应得 206）。
		return s.fetchAndStreamNoCondition(ctx, w, ua, base, final, tmp, h1, h2, hash, filename)
	case resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent:
		return false, fmt.Errorf("files: %s: status %s", url, resp.Status)
	}

	// 206 = 从 .tmp 续传；200 = 全量（覆盖旧 .tmp）
	appending := resp.StatusCode == http.StatusPartialContent && start > 0
	if !appending {
		start = 0
	}

	// 只有「全量 200 + 客户端在场 + 客户端没带 Range」才能安全地边下边发：
	// 客户端带 Range 的请求（元数据探测）必须回 206 精确区间，
	// 续传场景发给客户端的应是完整文件而非剩余片段——两者都降级为纯落盘。
	streaming := w != nil && !appending
	cw := w
	if !streaming {
		cw = nil
	}

	// ---- 客户端响应头（仅 streaming 模式） ----
	if streaming {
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
	}

	// ---- 落盘 + 哈希 + （streaming 模式下）流式转发 ----
	flags := os.O_CREATE | os.O_WRONLY
	if appending {
		flags |= os.O_APPEND
	} else {
		flags |= os.O_TRUNC
	}
	f, err := os.OpenFile(tmp, flags, 0o644)
	if err != nil {
		return false, fmt.Errorf("files: open tmp: %w", err)
	}
	defer f.Close()

	h, _ := blake2b.New256(nil) // 路径哈希算法：warehouse PATH_HASHER = blake2_256
	if appending {
		// 续传时哈希要包含已下载部分
		prev, err := os.Open(tmp)
		if err != nil {
			return false, fmt.Errorf("files: reopen tmp: %w", err)
		}
		if _, err := io.Copy(h, prev); err != nil {
			prev.Close()
			return false, fmt.Errorf("files: hash tmp: %w", err)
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
				return false, fmt.Errorf("files: write tmp: %w", werr)
			}
			h.Write(buf[:n])
			if cw != nil {
				if _, werr := cw.Write(buf[:n]); werr != nil {
					return false, errClientGone{werr}
				}
				if fl, ok := cw.(http.Flusher); ok {
					fl.Flush()
				}
			}
			written += int64(n)
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return false, fmt.Errorf("files: read upstream: %w", rerr)
		}
	}

	// ---- blake2b-256 闸门：URL 路径即凭据 ----
	got := hex.EncodeToString(h.Sum(nil))
	want := strings.ToLower(h1 + h2 + hash)
	if got != want {
		os.Remove(tmp)
		os.Remove(etagFile)
		return false, fmt.Errorf("files: blake2b256 mismatch: got %s want %s (file discarded)", got, want)
	}
	if err := f.Sync(); err != nil {
		return false, fmt.Errorf("files: sync tmp: %w", err)
	}
	f.Close()

	// 上游 ETag 存档（供下次续传一致性判断）
	if et := resp.Header.Get("ETag"); et != "" {
		if err := writeFileAtomic(etagFile, []byte(et)); err != nil {
			return false, err
		}
	}
	if err := os.Rename(tmp, final); err != nil {
		return false, fmt.Errorf("files: promote %s: %w", final, err)
	}
	log.Printf("files: stored %s/%s (%d bytes this run, blake2b256 ok)", h1, filename, written)
	return streaming, nil
}

// fetchFresh 不带任何条件头重新全量下载（本地 .tmp 已不可信时）。
func (s *FileStore) fetchFresh(ctx context.Context, w http.ResponseWriter, ua, base, final, tmp, h1, h2, hash, filename string) (bool, error) {
	os.Remove(final + ".etag")
	os.Remove(tmp)
	return s.fetchAndStream(ctx, w, ua, base, final, tmp, h1, h2, hash, filename)
}

// fetchAndStreamNoCondition 保留 .tmp 续传，但只发 Range 不发 If-None-Match
// （上游对条件请求回 304 无视 Range 时的重试路径）。
func (s *FileStore) fetchAndStreamNoCondition(ctx context.Context, w http.ResponseWriter, ua, base, final, tmp, h1, h2, hash, filename string) (bool, error) {
	// 与 fetchAndStream 相同的续传准备，但 resuming 视为 false（不再带条件头）
	// ——直接构造带 start 的请求。为避免改动 fetchAndStream 签名，
	// 这里通过临时移除 .etag 文件的方式让它走"Range 但无条件头"分支。
	etagFile := final + ".etag"
	saved, _ := os.ReadFile(etagFile)
	os.Remove(etagFile)
	streamed, err := s.fetchAndStream(ctx, w, ua, base, final, tmp, h1, h2, hash, filename)
	if err != nil && saved != nil && !errors2IsClientGone(err) {
		// 失败了把 etag 放回去，供下次判断
		_ = writeFileAtomic(etagFile, saved)
	}
	return streamed, err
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
