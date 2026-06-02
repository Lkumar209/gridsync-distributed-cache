FROM python:3.11-slim AS builder

WORKDIR /build

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml setup.py ./
COPY cython_ext/ ./cython_ext/
COPY gridsync/ ./gridsync/

RUN pip install --no-cache-dir cython && \
    pip install --no-cache-dir -e ".[build]" && \
    python setup.py build_ext --inplace

# ---- Runtime image ----
FROM python:3.11-slim AS runtime

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    libgomp1 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build /app
COPY scripts/ ./scripts/

RUN pip install --no-cache-dir -e ".[runtime]"

ENV PYTHONUNBUFFERED=1
ENV LOG_LEVEL=INFO

EXPOSE 7000 7010

ENTRYPOINT ["python", "-m", "gridsync.main"]
