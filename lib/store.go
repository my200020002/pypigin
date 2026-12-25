// Package store 提供包索引的磁盘存储与上游拉取。
//
// 设计（当前阶段：纯透传，不改写字节）：
//   - 索引页按「包名/格式」落盘到 cache/ 目录，上游 ETag 存伴随文件
//   - 上游返回的 ETag 透传给客户端（内容与上游字节一致，合法）
//   - TTL 到期后用条件请求（If-None-Match）向上游 revalidate，
//     上游 304 则本地缓存继续有效，避免重复传输大索引
//
// 目录布局：
//   cache/simple/<pkg>/index.json        索引正文（PEP 691 JSON）
//   cache/simple/<pkg>/index.json.etag   上游 ETag
//   cache/simple/<pkg>/index.html        索引正文（PEP 503 HTML，按格式分开）
//   cache/simple/<pkg>/index.html.etag
package store

import (
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Format 是 /simple/ 索引的表示格式。
type Format string

const (
	FormatJSON Format = "json"
	FormatHTML Format = "html"
)

// Index 是一个索引页的磁盘缓存条目：正文 + 上游 ETag。
type Index struct {
	Body []byte
	ETag string // 上游 ETag，透传给客户端；空表示没有
}

// UpstreamStore 从上游 Simple 索引拉取，缓存落盘到 CacheDir。
//
// 支持多个上游（按序故障转移）：某个上游返回 429/403（被限流/ban）
// 时进入冷却期（尊重 Retry-After，缺省 Cooldown），冷却期内跳过它换下一个。
// Offline=true 时不发任何上游请求，仅服务磁盘缓存。
type UpstreamStore struct {
	Upstreams []string // 上游基址列表，如 https://mirrors.bfsu.edu.cn/pypi/web
	CacheDir  string   // 磁盘缓存根目录，如 data/cache
	TTL       time.Duration
	Cooldown  time.Duration // 429/403 默认冷却时间
	Offline   bool          // 离线模式：只读本地缓存
	Client    *http.Client

	mu       sync.Mutex
	cooldown map[string]time.Time // 上游 → 冷却截止时间
}

// DefaultTTL 是索引缓存的默认有效期（300 秒）。
const DefaultTTL = 300 * time.Second

// DefaultCooldown 是被限流(429/403)后的默认冷却时间。
const DefaultCooldown = 60 * time.Second

// NewUpstreamStore 按配置创建存储。
// 超时策略：等上游响应头 HeaderTimeout（快速发现死镜像），
// 响应体阶段不设总超时（大文件合法地慢），由调用方的活跃超时兜底。
func NewUpstreamStore(cfg *Config) (*UpstreamStore, error) {
	transport := &http.Transport{
		ResponseHeaderTimeout: cfg.HeaderTimeout,
		TLSHandshakeTimeout:   10 * time.Second,
		MaxIdleConnsPerHost:   16,
	}
	if cfg.UpstreamTLSInsecure {
		// 自签证书/企业中间人代理场景；仅限可信内网
		transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	}
	s := &UpstreamStore{
		Upstreams: cfg.Upstreams,
		CacheDir:  cfg.CacheDir,
		TTL:       cfg.CacheTTL,
		Cooldown:  cfg.UpstreamCooldown,
		Offline:   cfg.Offline,
		Client:    &http.Client{Transport: transport},
		cooldown:  make(map[string]time.Time),
	}
	if err := os.MkdirAll(filepath.Join(cfg.CacheDir, "simple"), 0o755); err != nil {
		return nil, fmt.Errorf("store: create cache dir: %w", err)
	}
	return s, nil
}

// Result 是一次 Get 的结果。
type Result struct {
	Index        Index
	Revalidated  bool // 本次是否走了上游（true = 网络拉取过）
	ContentType  string
}

// ErrNotFound 上游明确表示没有这个包（404）。
var ErrNotFound = errors.New("package not found on upstream")

// Get 返回包索引（磁盘缓存优先）。ua 为客户端的 User-Agent，拉上游时透传
// （镜像普遍对浏览器/uv/pip UA 放行，对代理 UA 限流）。
// 客户端 If-None-Match 由调用方（HTTP 层）对比 Result.Index.ETag 决定 304/200。
func (s *UpstreamStore) Get(name string, format Format, ua string) (*Result, error) {
	pkg := NormalizeName(name)

	// 先按请求格式找缓存槽；没命中再试另一槽
	// （上游可能忽略 Accept 协商，实际内容按另一格式落盘）
	slot := format
	body, etag, ct, err := s.readDisk(pkg, slot)
	if err != nil {
		other := FormatHTML
		if format == FormatHTML {
			other = FormatJSON
		}
		body, etag, ct, err = s.readDisk(pkg, other)
		if err == nil {
			slot = other // 在另一槽位找到了
		} else {
			body, etag, ct = nil, "", ""
		}
	}
	// 离线模式：过期与否不重要（无法 revalidate），有缓存就用
	if body != nil && (s.Offline || !s.expired(pkg, slot)) {
		return &Result{Index: Index{Body: body, ETag: etag}, ContentType: ct}, nil
	}

	// 离线模式：本地没有就是没有，不尝试上游
	if s.Offline {
		return nil, ErrNotFound
	}

	// 无缓存或已过期：向上游请求（有旧 ETag 则带条件头）
	var staleETag, diskCT string
	if body != nil {
		staleETag = etag
		diskCT = ct
	}
	idx, ct, actual, _, err := s.fetchUpstream(pkg, format, ua, staleETag)
	if err != nil {
		// 上游不可达时降级用旧缓存（镜像挂了不等于包没了）
		if err == nil || errors.Is(err, ErrNotFound) || staleETag == "" {
			return nil, err
		}
		if body != nil {
			return &Result{Index: Index{Body: body, ETag: etag}, ContentType: diskCT}, nil
		}
		return nil, err
	}

	// 上游 304（内容未变）：本地缓存继续用，只刷新时间戳
	if idx == nil {
		s.touch(pkg, slot)
		return &Result{Index: Index{Body: body, ETag: etag}, ContentType: diskCT}, nil
	}

	// 上游 200：新内容按「实际格式」落盘（正文 + ETag 原子写入）。
	// 上游可能忽略 Accept 协商（如阿里云对 JSON 请求回 HTML），
	// 落盘槽位以响应的 Content-Type 为准，缓存键永远真实。
	if err := s.writeDisk(pkg, actual, idx, ct); err != nil {
		return nil, err
	}
	return &Result{Index: *idx, Revalidated: true, ContentType: ct}, nil
}

// fetchUpstream 向上游拉索引，被限流/ban 时自动切换下一个上游。
// 返回 (index, contentType, actualFormat, refreshed, err)；
// index == nil 且 err == nil 表示上游 304。
// actualFormat 由响应 Content-Type 判定，可能与请求的 format 不同。
func (s *UpstreamStore) fetchUpstream(pkg string, format Format, ua, staleETag string) (*Index, string, Format, bool, error) {
	var lastErr error
	for _, base := range s.usableUpstreams() {
		idx, ct, actual, ok, err := s.fetchOne(base, pkg, format, ua, staleETag)
		if err == nil {
			return idx, ct, actual, ok, nil
		}
		// 404 说明这个镜像确实没有该包：换一家再问
		//（不同镜像同步进度可能不同，只有全部 404 才对客户端报 ErrNotFound）
		if errors.Is(err, ErrNotFound) {
			if lastErr == nil {
				lastErr = err
			}
			continue
		}
		lastErr = err
		// 其余错误（网络/5xx/429冷却）→ 换下一个上游
	}
	return nil, "", FormatHTML, false, lastErr
}

// usableUpstreams 返回未处于冷却期的上游列表（保持配置顺序）。
// 全部都在冷却期时仍返回全部（宁可再撞一次也不直接失败）。
func (s *UpstreamStore) usableUpstreams() []string {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	usable := make([]string, 0, len(s.Upstreams))
	for _, u := range s.Upstreams {
		if until, ok := s.cooldown[u]; !ok || now.After(until) {
			usable = append(usable, u)
		}
	}
	if len(usable) == 0 {
		return s.Upstreams
	}
	return usable
}

// coolDown 将上游置入冷却期（429/403 被限流时调用）。
func (s *UpstreamStore) coolDown(base string, resp *http.Response) {
	d := s.Cooldown
	if ra := resp.Header.Get("Retry-After"); ra != "" {
		if secs, err := strconv.Atoi(ra); err == nil && secs > 0 {
			d = time.Duration(secs) * time.Second
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cooldown[base] = time.Now().Add(d)
	log.Printf("store: upstream %s rate-limited, cooling down %s", base, d)
}

// fetchOne 向指定上游拉一次索引。ua 为客户端 UA（透传）。
func (s *UpstreamStore) fetchOne(base, pkg string, format Format, ua, staleETag string) (*Index, string, Format, bool, error) {
	url := fmt.Sprintf("%s/simple/%s/", base, pkg)
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return nil, "", FormatHTML, false, fmt.Errorf("store: build request: %w", err)
	}
	if format == FormatJSON {
		req.Header.Set("Accept", "application/vnd.pypi.simple.v1+json, application/vnd.pypi.simple.v1+html;q=0.2, text/html;q=0.01")
	} else {
		req.Header.Set("Accept", "text/html")
	}
	// 透传客户端 UA：镜像普遍对 uv/pip/浏览器 UA 放行，
	// 对自报代理 UA 反而容易触发限流（镜像按客户端类型做了区分）
	if ua != "" {
		req.Header.Set("User-Agent", ua)
	} else {
		req.Header.Set("User-Agent", "pypigin/0.1.0")
	}
	if staleETag != "" {
		req.Header.Set("If-None-Match", staleETag)
	}

	start := time.Now()

	// sizeHint 仅用于日志（响应体实际大小以读到的为准）
	resp, err := s.Client.Do(req)
	if err != nil {
		return nil, "", FormatHTML, false, fmt.Errorf("store: fetch %s: %w", url, err)
	}
	defer resp.Body.Close()

	// [server]->[bfsu] GET https://.../simple/regex/ 200 612ms
	Infof("%s %s %s %s %s",
		Direction("[server]->", "["+UpstreamLabel(base)+"]"),
		req.Method,
		url,
		StatusColor(resp.StatusCode),
		time.Since(start),
	)

	switch {
	case resp.StatusCode == http.StatusNotModified:
		return nil, "", FormatHTML, true, nil
	case resp.StatusCode == http.StatusNotFound:
		return nil, "", FormatHTML, false, ErrNotFound
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusForbidden:
		// 被限流/ban：冷却该上游，返回错误让外层换下一个
		s.coolDown(base, resp)
		return nil, "", FormatHTML, false, fmt.Errorf("store: fetch %s: status %s (cooling down)", url, resp.Status)
	case resp.StatusCode != http.StatusOK:
		return nil, "", FormatHTML, false, fmt.Errorf("store: fetch %s: status %s", url, resp.Status)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, "", FormatHTML, false, fmt.Errorf("store: read body from %s: %w", url, err)
	}
	return &Index{Body: body, ETag: resp.Header.Get("ETag")}, resp.Header.Get("Content-Type"), formatOf(resp.Header.Get("Content-Type")), true, nil
}

// ---- 磁盘布局 ----

func (s *UpstreamStore) dir(pkg string) string {
	return filepath.Join(s.CacheDir, "simple", pkg)
}

func (s *UpstreamStore) bodyFile(pkg string, format Format) string {
	name := "index.json"
	if format == FormatHTML {
		name = "index.html"
	}
	return filepath.Join(s.dir(pkg), name)
}

func (s *UpstreamStore) etagFile(pkg string, format Format) string {
	return s.bodyFile(pkg, format) + ".etag"
}

func (s *UpstreamStore) metaFile(pkg string, format Format) string {
	return s.bodyFile(pkg, format) + ".meta"
}

func (s *UpstreamStore) readDisk(pkg string, format Format) (body []byte, etag, contentType string, err error) {
	body, err = os.ReadFile(s.bodyFile(pkg, format))
	if err != nil {
		return nil, "", "", err
	}
	etagB, _ := os.ReadFile(s.etagFile(pkg, format))
	ctB, _ := os.ReadFile(s.metaFile(pkg, format))
	return body, string(etagB), string(ctB), nil
}

func (s *UpstreamStore) writeDisk(pkg string, format Format, idx *Index, contentType string) error {
	if err := os.MkdirAll(s.dir(pkg), 0o755); err != nil {
		return fmt.Errorf("store: mkdir %s: %w", s.dir(pkg), err)
	}
	if err := writeFileAtomic(s.bodyFile(pkg, format), idx.Body); err != nil {
		return err
	}
	if err := writeFileAtomic(s.etagFile(pkg, format), []byte(idx.ETag)); err != nil {
		return err
	}
	return writeFileAtomic(s.metaFile(pkg, format), []byte(contentType))
}

func (s *UpstreamStore) expired(pkg string, format Format) bool {
	if s.TTL <= 0 {
		return false // 不再过期（仅手动刷新）
	}
	fi, err := os.Stat(s.bodyFile(pkg, format))
	if err != nil {
		return true
	}
	return time.Since(fi.ModTime()) > s.TTL
}

func (s *UpstreamStore) touch(pkg string, format Format) {
	now := time.Now()
	_ = os.Chtimes(s.bodyFile(pkg, format), now, now)
}

// writeFileAtomic 先写临时文件再 rename，避免半写状态被读到。
func writeFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return fmt.Errorf("store: write %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("store: rename %s -> %s: %w", tmp, path, err)
	}
	return nil
}

// formatOf 由响应的 Content-Type 判定实际格式。
func formatOf(ct string) Format {
	if strings.Contains(ct, "application/vnd.pypi.simple.v1+json") {
		return FormatJSON
	}
	return FormatHTML
}

// NormalizeName 按 PEP 503 规范化包名：小写，连字符/下划线/点统一为 -。
func NormalizeName(name string) string {
	repl := strings.NewReplacer("_", "-", ".", "-")
	return repl.Replace(strings.ToLower(name))
}
