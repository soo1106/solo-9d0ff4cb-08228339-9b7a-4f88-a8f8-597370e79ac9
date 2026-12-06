FROM python:3.11-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PACKAGE_DATA_DIR=/data

WORKDIR /app

# 先装依赖以利用 Docker 层缓存
COPY requirements.txt ./
RUN python -m pip install --upgrade pip && \
    pip install -r requirements.txt

# 拷贝应用与验证脚本（verify_e2e.py 仅用标准库，也可在容器内对服务自测）
COPY app ./app
COPY scripts ./scripts

# 定长包与清单目录；docker-compose 会把宿主 ./data 绑定挂载到这里
RUN mkdir -p /data
VOLUME ["/data"]
EXPOSE 8000

HEALTHCHECK --interval=5s --timeout=3s --start-period=6s --retries=12 \
    CMD python -c "import json,urllib.request; r=urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2); assert r.status==200, r.status; json.load(r)" || exit 1

# 本地打包演示：以 root 运行以保证绑定挂载的 ./data 在不同宿主属主下均可写。
# 生产硬化时可改为非 root 并把宿主 ./data chown 到对应 uid（见 DELIVERY.md 余项）。
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
