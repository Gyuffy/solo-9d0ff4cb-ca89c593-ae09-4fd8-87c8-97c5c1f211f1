# 绘图排障 API —— 纯 Python 标准库实现，无需 pip 安装任何依赖。
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app \
    HOST=0.0.0.0 \
    PORT=8080 \
    PLOTTER_STROKE_DELAY_MS=20 \
    PLOTTER_DATA_DIR=/data

WORKDIR /app

# 持久化数据目录（WAL 日志 + 压实快照），由 compose 命名卷挂载
RUN mkdir -p /data

# 先拷贝代码（无第三方依赖，构建只需复制文件）
COPY app ./app
COPY scripts ./scripts
COPY tests ./tests
COPY README.md ./README.md

EXPOSE 8080

# 容器级健康检查（标准库 urllib，不依赖 curl）
HEALTHCHECK --interval=5s --timeout=4s --start-period=3s --retries=12 \
    CMD python -c "import urllib.request; r=urllib.request.urlopen('http://127.0.0.1:8080/health', timeout=3); raise SystemExit(0 if r.status == 200 else 1)"

CMD ["python", "-m", "app.server"]
