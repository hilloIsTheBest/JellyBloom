FROM mcr.microsoft.com/playwright/python:v1.58.0-noble
RUN pip install --no-cache-dir playwright==1.58.0
WORKDIR /app
COPY hls_browser.py ./
ENV PYTHONUNBUFFERED=1 HLS_RESOLVER_BIND=0.0.0.0
USER pwuser
CMD ["python3", "hls_browser.py", "serve"]
