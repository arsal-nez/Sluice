FROM python:3.12-slim

WORKDIR /app

# System deps for confluent-kafka (librdkafka) wheels are bundled; no apt needed.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY policy.yaml .
COPY sluice_agent ./sluice_agent
COPY evals ./evals

# Non-root
RUN useradd -u 10001 -r -s /usr/sbin/nologin agent && chown -R agent /app
USER agent

ENTRYPOINT ["python", "-m", "sluice_agent.main"]
CMD ["--limit", "5"]
