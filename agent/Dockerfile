FROM python:3.12-slim

WORKDIR /app

# System deps for confluent-kafka (librdkafka) wheels are bundled; no apt needed.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY policy.yaml .
COPY sluice_agent ./sluice_agent
COPY evals ./evals

# Non-root. /data holds the append-only audit log (a named volume inherits this
# ownership on first mount, so the non-root user can write it).
RUN useradd -u 10001 -r -s /usr/sbin/nologin agent \
    && mkdir -p /data && chown -R agent /app /data
USER agent

ENTRYPOINT ["python", "-m", "sluice_agent.main"]
CMD ["--limit", "5"]
