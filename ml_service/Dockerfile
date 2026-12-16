FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir \
      --extra-index-url https://download.pytorch.org/whl/cpu \
      -r requirements.txt
COPY . .
ENV REDIS_HOST=redis
ENV REDIS_PORT=6379
ENV WS_PORT=8765 HTTP_PORT=8080
EXPOSE 8765 8080
CMD ["python3", "-u", "service.py"]
