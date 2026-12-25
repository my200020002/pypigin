package main

import (
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"pypigin/lib"

	"github.com/gin-gonic/gin"
)

const (
	listenAddr = ":8180"
	// 数据根目录：索引缓存与包文件都在其下（Docker 只挂一个卷）
	//   $DATA_DIR/cache/simple/...   索引缓存
	//   $DATA_DIR/packages/...        包文件
	dataDir = "data"
	// 上游镜像列表：按序故障转移。北外主用，清华/南大备用。
	// 各家 /packages/ 布局一致（bandersnatch 方案），互切无需改路径。
	upstreams = "https://mirrors.bfsu.edu.cn/pypi/web," +
		"https://mirrors.tuna.tsinghua.edu.cn/pypi/web," +
		"https://mirror.nju.edu.cn/pypi/web"
)

func main() {
	cfg, err := store.LoadConfig(".env")
	if err != nil {
		log.Fatal(err)
	}
	store.SetLog(cfg.LogLevel)
	pkgStore, err := store.NewUpstreamStore(cfg)
	if err != nil {
		log.Fatal(err)
	}
	files, err := store.NewFileStore(cfg, pkgStore)
	if err != nil {
		log.Fatal(err)
	}

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()

	// 打印所有请求：方法、完整 URL、header、body
	r.Use(requestLogger)

	// ---- 索引页处理器（prefix 用于 301 规范化重定向时保持原前缀） ----
	serveSimple := func(prefix, raw string, c *gin.Context) {
		pkg := store.NormalizeName(raw)
		if raw != pkg {
			c.Redirect(http.StatusMovedPermanently, prefix+pkg+"/")
			return
		}

		// 内容协商：JSON 优先（与 uv 的 Accept 一致）
		format := store.FormatJSON
		if !acceptsJSON(c.Request.Header) {
			format = store.FormatHTML
		}

		res, err := pkgStore.Get(pkg, format, c.Request.UserAgent())
		if err != nil {
			if err == store.ErrNotFound {
				c.String(http.StatusNotFound, "no such package")
				return
			}
			log.Printf("simple %s: %v", pkg, err)
			c.String(http.StatusServiceUnavailable, "upstream index unavailable; retry shortly")
			return
		}

		// 客户端条件请求：透传上游 ETag，命中则 304
		c.Header("Vary", "Accept") // 同一 URL 按协商返回 JSON/HTML，缓存需区分
		if res.Index.ETag != "" {
			c.Header("ETag", res.Index.ETag)
			if c.Request.Header.Get("If-None-Match") == res.Index.ETag {
				c.Status(http.StatusNotModified)
				return
			}
		}
		if res.ContentType == "" {
			res.ContentType = "text/html"
		}
		c.Header("Cache-Control", "public, max-age=600")
		c.Data(http.StatusOK, res.ContentType, res.Index.Body)
	}

	// ---- 包文件处理器 ----
	serveFile := func(c *gin.Context, h1, h2, hash, filename string) {
		files.ServeFile(c.Writer, c.Request, h1, h2, hash, filename)
	}

	// ---- 四种前缀的索引 + 对应附件路由 ----
	//
	// 前缀              索引                     附件（由页内 ../../ 相对路径自然对齐）
	// /pypi/web/   /pypi/web/simple/<pkg>/   /pypi/web/packages/<h1>/<h2>/<hash>/<f>
	// /pypi/       /pypi/simple/<pkg>/       /pypi/packages/<h1>/<h2>/<hash>/<f>
	// /            /simple/<pkg>/            /packages/<h1>/<h2>/<hash>/<f>
	// /pypi/       /pypi/<pkg>/              /packages/<h1>/<h2>/<hash>/<f>（上溯两级到根）
	//
	// gin 路由树不允许 /pypi/:param 与 /pypi/web 静态段并存，
	// /pypi 下统一走 catch-all 手工分发。
	simpleAt := func(prefix string) gin.HandlerFunc {
		return func(c *gin.Context) { serveSimple(prefix, c.Param("package"), c) }
	}

	r.GET("/simple/:package", func(c *gin.Context) {
		c.Redirect(http.StatusMovedPermanently, "/simple/"+store.NormalizeName(c.Param("package"))+"/")
	})
	r.GET("/simple/:package/", simpleAt("/simple/"))
	r.GET("/packages/:h1/:h2/:hash/:filename", func(c *gin.Context) {
		serveFile(c, c.Param("h1"), c.Param("h2"), c.Param("hash"), c.Param("filename"))
	})

	r.GET("/pypi/*rest", func(c *gin.Context) {
		rest := strings.Trim(c.Param("rest"), "/")
		if rest == "" {
			c.String(http.StatusNotFound, "no such index")
			return
		}
		parts := strings.Split(rest, "/")
		switch {
		case len(parts) >= 3 && parts[0] == "web" && parts[1] == "simple":
			serveSimple("/pypi/web/simple/", parts[2], c)
		case len(parts) >= 2 && parts[0] == "simple":
			serveSimple("/pypi/simple/", parts[1], c)
		case len(parts) == 6 && parts[0] == "web" && parts[1] == "packages":
			serveFile(c, parts[2], parts[3], parts[4], parts[5])
		case len(parts) == 5 && parts[0] == "packages":
			serveFile(c, parts[1], parts[2], parts[3], parts[4])
		case len(parts) == 1 && parts[0] != "web" && parts[0] != "simple" && parts[0] != "packages":
			// /pypi/<pkg>/ 形式（无 simple 段）
			serveSimple("/pypi/", parts[0], c)
		default:
			c.String(http.StatusNotFound, "no such index")
		}
	})

	// 其他所有路径统一处理
	r.NoRoute(func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"msg": "ok"})
	})

	log.Printf("listening on %s, upstreams: %v, data %s, offline=%v tls-insecure=%v",
		cfg.ListenAddr, cfg.Upstreams, cfg.DataDir, cfg.Offline, cfg.UpstreamTLSInsecure)
	if err := r.Run(cfg.ListenAddr); err != nil {
		log.Fatal(err)
	}
}

// acceptsJSON 判断客户端 Accept 是否声明了 PEP 691 JSON。
func acceptsJSON(h http.Header) bool {
	accepts := h.Values("Accept")
	if len(accepts) == 0 {
		return false
	}
	return strings.Contains(strings.Join(accepts, ", "), "application/vnd.pypi.simple.v1+json")
}

func requestLogger(c *gin.Context) {
	start := time.Now()

	c.Next()

	// [client]-> GET /url 200 1.2ms
	store.Infof("%s %s %s %s %s ip=%s",
		store.Direction("[client]->", ""),
		store.MethodColor(c.Request.Method),
		fullURL(c.Request),
		store.StatusColor(c.Writer.Status()),
		time.Since(start),
		c.ClientIP(),
	)

	// header 仅 debug 级别打印。
	// 注：不读请求 body——所有路由均为 GET，body 恒为空，
	// ReadAll 只会产生无意义的内存拷贝
	if store.Debug() {
		log.Printf("headers:\n%s", formatHeaders(c.Request.Header))
	}
}

func fullURL(r *http.Request) string {
	s := r.URL.Path
	if r.URL.RawQuery != "" {
		s += "?" + r.URL.RawQuery
	}
	return s
}

func formatHeaders(h http.Header) string {
	var b strings.Builder
	for k, vs := range h {
		fmt.Fprintf(&b, "  %s: %s\n", k, strings.Join(vs, ", "))
	}
	return strings.TrimRight(b.String(), "\n")
}
