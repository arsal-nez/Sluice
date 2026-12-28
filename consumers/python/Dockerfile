FROM python:3.12-slim
WORKDIR /app
RUN useradd --system --uid 10002 consumer
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY consumer.py .
USER consumer
CMD ["python", "-u", "consumer.py"]
