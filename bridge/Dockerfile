FROM python:3.12-alpine
RUN apk add --no-cache ffmpeg
WORKDIR /app
COPY webhook.py strict_pipeline.py strm_subtitles.py state_store.py hls_sources.py hls_benchmark.py audio_policy.py original_language.py source_selection.py ./
ENV PYTHONUNBUFFERED=1
HEALTHCHECK --interval=30s --timeout=5s CMD wget -qO- http://127.0.0.1:5002/healthz || exit 1
CMD ["python3", "webhook.py"]
