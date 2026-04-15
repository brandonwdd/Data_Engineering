FROM python:3.11-slim
RUN apt-get update && apt-get install -y openjdk-21-jre-headless procps && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
CMD ["python", "src/orchestration/run_pipeline.py", "--config", "configs/pipeline.yaml"]
