FROM python:3.11-alpine

# Node 用于执行抖音签名 JS；requests 为唯一第三方 Python 依赖
RUN apk add --no-cache nodejs && \
    pip install --no-cache-dir requests -i https://pypi.tuna.tsinghua.edu.cn/simple

WORKDIR /app
COPY . /app

ENV PORT=8765
EXPOSE 8765

CMD ["python3", "server.py"]
