// Package store 的配置加载：环境变量 > .env 文件 > 代码默认值。
//
// 读取的变量统一带 PYPIGIN_ 前缀：
//
//	PYPIGIN_LISTEN_ADDR                    监听地址（容器内必须 0.0.0.0）
//	PYPIGIN_UPSTREAMS                      逗号分隔的上游镜像列表（按序故障转移）
//	PYPIGIN_DATA_DIR                       数据根目录（cache/ 与 packages/ 在其下）
//	PYPIGIN_CACHE_TTL_SECONDS              索引缓存有效期（秒）
//	PYPIGIN_UPSTREAM_COOLDOWN_SECONDS      429/403 默认冷却（秒）
//	PYPIGIN_DOWNLOAD_STALL_SECONDS         下载活跃超时（秒）
//	PYPIGIN_UPSTREAM_HEADER_TIMEOUT_SECONDS 等上游响应头超时（秒）
//	PYPIGIN_LOG_LEVEL                      日志级别 debug/info/warn/error
//	                                       debug 级别自动启用彩色与请求头打印
//	PYPIGIN_OFFLINE                        离线模式：只服务本地缓存，不请求上游
package store

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Config 是 pypigin 的运行配置。
type Config struct {
	ListenAddr string
	Upstreams  []string

	DataDir   string
	CacheDir  string // DataDir/cache
	PackagesDir string // DataDir/packages

	CacheTTL         time.Duration
	UpstreamCooldown time.Duration
	DownloadStall    time.Duration
	HeaderTimeout    time.Duration

	LogColor bool // 派生：LogLevel == debug
	LogLevel string

	// Offline 离线模式：只服务本地缓存（索引走 data/cache，附件走
	// data/packages），绝不请求上游。内网部署时置 true 即可成为
	// 独立镜像服务器；未命中的内容返回 404 而不是 503（没有上游可重试）
	Offline bool

	// UpstreamTLSInsecure 跳过上游 TLS 证书校验（自签/企业代理场景）。
	// 仅用于可信内网；公网镜像请保持 false
	UpstreamTLSInsecure bool
}

// 代码默认值（.env 与环境变量都缺失时使用）
const (
	DefaultListenAddr = "0.0.0.0:8180"
	DefaultUpstreams  = "https://mirrors.bfsu.edu.cn/pypi/web,https://mirrors.tuna.tsinghua.edu.cn/pypi/web,https://mirror.nju.edu.cn/pypi/web"
	DefaultDataDir    = "data"
)

// LoadConfig 组装配置：环境变量 > .env > 默认值。
// envFile 为 .env 路径（不存在则跳过，不报错）。
func LoadConfig(envFile string) (*Config, error) {
	// .env 只填充「尚未设置」的环境变量，不覆盖已有值
	if err := loadDotEnv(envFile); err != nil {
		return nil, err
	}

	cfg := &Config{
		ListenAddr: envStr("LISTEN_ADDR", DefaultListenAddr),
		DataDir:    envStr("DATA_DIR", DefaultDataDir),
		LogLevel:   strings.ToLower(envStr("LOG_LEVEL", "info")),
		Offline:    envBool("OFFLINE", false),
	}
	cfg.LogColor = cfg.LogLevel == "debug"
	cfg.CacheDir = filepath.Join(cfg.DataDir, "cache")
	cfg.PackagesDir = filepath.Join(cfg.DataDir, "packages")

	// 上游列表：逗号分隔，去空白，去尾斜杠
	for _, u := range strings.Split(envStr("UPSTREAMS", DefaultUpstreams), ",") {
		if u = strings.TrimSpace(u); u != "" {
			cfg.Upstreams = append(cfg.Upstreams, strings.TrimRight(u, "/"))
		}
	}
	if len(cfg.Upstreams) == 0 {
		return nil, fmt.Errorf("config: PYPIGIN_UPSTREAMS is empty")
	}

	cfg.CacheTTL = envSeconds("CACHE_TTL_SECONDS", DefaultTTL)
	cfg.UpstreamCooldown = envSeconds("UPSTREAM_COOLDOWN_SECONDS", DefaultCooldown)
	cfg.DownloadStall = envSeconds("DOWNLOAD_STALL_SECONDS", 60*time.Second)
	cfg.HeaderTimeout = envSeconds("UPSTREAM_HEADER_TIMEOUT_SECONDS", 10*time.Second)
	cfg.UpstreamTLSInsecure = envBool("UPSTREAM_TLS_INSECURE", false)
	return cfg, nil
}

// ---- .env 极简解析 ----

// loadDotEnv 逐行读取 KEY=VALUE；仅当该 KEY 尚未在环境里时 setenv。
// 支持 # 注释与 KEY 周围的空白；不支持引号转义（我们的值都不需要）。
func loadDotEnv(path string) error {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // 没有 .env 是正常情况
		}
		return fmt.Errorf("config: open %s: %w", path, err)
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if k == "" {
			continue
		}
		// 环境变量优先：已存在则不覆盖
		if _, exists := os.LookupEnv(k); exists {
			continue
		}
		if err := os.Setenv(k, v); err != nil {
			return fmt.Errorf("config: setenv %s: %w", k, err)
		}
	}
	return sc.Err()
}

// ---- 取值辅助：变量名自动加 PYPIGIN_ 前缀 ----

func envStr(key, def string) string {
	if v, ok := os.LookupEnv("PYPIGIN_" + key); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return def
}

func envBool(key string, def bool) bool {
	switch strings.ToLower(envStr(key, strconv.FormatBool(def))) {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	}
	return def
}

// envSeconds 读「秒数」变量并转 time.Duration。
func envSeconds(key string, def time.Duration) time.Duration {
	s := envStr(key, "")
	if s == "" {
		return def
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 {
		return def
	}
	return time.Duration(n) * time.Second
}
