FROM node:22-bookworm-slim@sha256:be979e5523c76fa4d5ca4ebd3099078f220aa47ec39c48ad5b5df9314debd6eb AS dashboard
WORKDIR /build
COPY dashboard/package.json dashboard/package-lock.json ./
RUN npm ci
COPY dashboard/index.html dashboard/vite.config.js ./
COPY dashboard/src/ src/
RUN npm run build

FROM python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt requirements-release.txt ./
RUN pip install --no-cache-dir -r requirements.txt -c requirements-release.txt \
    && useradd --no-create-home --uid 10001 kairo
COPY engine/ engine/
COPY tests/ tests/
COPY tools/ tools/
COPY --from=dashboard /build/dist/ dashboard/dist/
USER kairo
CMD ["python", "-m", "uvicorn", "engine.api:app", "--host", "0.0.0.0"]
