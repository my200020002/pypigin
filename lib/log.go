// 日志辅助：级别控制 + debug 模式下的 ANSI 颜色 + 方向标注。
//
// 约定：
//   - LOG_LEVEL=debug 时自动启用彩色（终端人读）与请求头打印；
//     其余级别为纯文本（给 docker logs / 收集器）
//   - 方向标注：进入本服务的请求 [client]->，
//     本服务发往上游的请求 [server]->[bfsu|tuna|nju]（取域名第二段做镜像名）
package store

import (
	"log"
	"net/url"
	"strings"
)

var (
	logLevel = "info"
	logColor = false
)

// SetLog 应用日志配置（main 启动时调用一次）。
func SetLog(level string) {
	logLevel = strings.ToLower(strings.TrimSpace(level))
	logColor = logLevel == "debug"
}

// Debug 是否处于 debug 级别。
func Debug() bool { return logLevel == "debug" }

// Infof 无条件输出（info 及以上都打印）。
func Infof(format string, args ...any) { log.Printf(format, args...) }

// Debugf 仅 debug 级别输出。
func Debugf(format string, args ...any) {
	if logLevel == "debug" {
		log.Printf(format, args...)
	}
}

// ANSI 颜色码（Windows 10+ 终端支持）。
const (
	cReset  = "\033[0m"
	cGreen  = "\033[32m"
	cYellow = "\033[33m"
	cRed    = "\033[31m"
	cBlue   = "\033[36m"
	cBold   = "\033[1m"
)

// MethodColor 方法名着色（debug 时）。
func MethodColor(m string) string {
	if !logColor {
		return m
	}
	return cBlue + m + cReset
}

// StatusColor 状态码着色：2xx 绿 / 3xx 黄 / 其余红。
func StatusColor(status int) string {
	s := itoa(status)
	if !logColor {
		return s
	}
	col := cRed
	switch {
	case status >= 200 && status < 300:
		col = cGreen
	case status >= 300 && status < 400:
		col = cYellow
	}
	return col + s + cReset
}

// Direction 方向标签着色。
//   dir: "[client]->" 或 "[server]->"
//   target: 空或 "[bfsu]"
func Direction(dir, target string) string {
	if !logColor {
		return dir + target
	}
	return cBold + dir + cReset + cYellow + target + cReset
}

// UpstreamLabel 从上游基址提取镜像短名：取域名的第二段。
//	mirrors.bfsu.edu.cn             → bfsu
//	mirrors.tuna.tsinghua.edu.cn    → tuna
//	mirror.nju.edu.cn               → nju
//	files.pythonhosted.org          → pythonhosted
// 提取失败时回退为完整 host。
func UpstreamLabel(baseURL string) string {
	u, err := url.Parse(baseURL)
	if err != nil || u.Host == "" {
		return "?"
	}
	host := u.Hostname()
	parts := strings.Split(host, ".")
	if len(parts) >= 2 {
		return parts[1]
	}
	return host
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [8]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}
