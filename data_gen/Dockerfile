FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir redis numpy
COPY . .
ENV REDIS_HOST=redis
ENV REDIS_PORT=6379
CMD ["python3", "-u", "generator.py"]
