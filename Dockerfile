# ---- 构建阶段 ----
FROM golang:1.27-alpine AS builder

WORKDIR /src

# 先拷依赖清单再拷源码，利用镜像层缓存：
# 改代码不重新下载模块，只有 go.mod/go.sum 变了才重新拉依赖
COPY go.mod go.sum ./
RUN go mod download

COPY . .
# CGO 关闭 → 纯静态二进制；-s -w 去符号表减体积
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/pypigin .

# 空数据目录（带属主信息带入运行镜像，见下）
RUN mkdir -p /out/data

# ---- 运行阶段 ----
# distroless static：无 shell、无包管理器、非 root，攻击面最小
# （需要进容器排查时临时换 busybox:1.37-musl 并把 ENTRYPOINT 改成 sh）
FROM gcr.io/distroless/static-debian12:nonroot

WORKDIR /app

COPY --from=builder /out/pypigin /app/pypigin
# 默认配置随镜像带上；运行时环境变量/compose env 优先级更高
COPY .env /app/.env
# 数据目录：nonroot 属主。首次挂 named volume 时，
# Docker 会以镜像里该目录的内容与属主初始化卷 → 非 root 也能写
COPY --from=builder --chown=nonroot:nonroot /out/data /app/data

ENV PYPIGIN_DATA_DIR=/app/data

USER nonroot
EXPOSE 8180

ENTRYPOINT ["/app/pypigin"]
