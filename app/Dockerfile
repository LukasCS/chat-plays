FROM python:3.13-slim
RUN pip install --no-cache-dir confluent-kafka==2.16.2
WORKDIR /app
COPY chatplays ./chatplays
COPY tests ./tests
ENV PYTHONUNBUFFERED=1
USER nobody
