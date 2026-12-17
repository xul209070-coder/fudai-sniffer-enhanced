# Independent build: no previously loaded fudai-sniffer image required.
FROM node:22-bookworm-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 TZ=Asia/Shanghai
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 python3-requests ca-certificates tzdata \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
# Copy only runtime sources. Never copy a local .env, Cookie, or state into an image.
COPY server.py index.html minipb.py signer.py sign.js abogus.mjs ab_sign.mjs /app/
RUN mkdir -p /app/state
EXPOSE 8765
CMD ["python3", "server.py"]
