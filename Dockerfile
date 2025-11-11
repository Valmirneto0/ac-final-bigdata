FROM python:3.9-slim

LABEL maintainer="IBMEC"
LABEL description="BigData MapReduce e PySpark"
LABEL version="1.0"

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    default-jre-headless \
    curl \
    wget \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH="${JAVA_HOME}/bin:${PATH}"
ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${SPARK_HOME}/sbin:${PATH}"
ENV PYTHONPATH="/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.5-src.zip"

WORKDIR /app

RUN wget -q https://archive.apache.org/dist/spark/spark-3.5.0/spark-3.5.0-bin-hadoop3.tgz && \
    tar -xzf spark-3.5.0-bin-hadoop3.tgz && \
    mv spark-3.5.0-bin-hadoop3 /opt/spark && \
    rm spark-3.5.0-bin-hadoop3.tgz

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY exercicio1/ ./exercicio1/
COPY exercicio2/ ./exercicio2/
COPY exercicio3/ ./exercicio3/
COPY exercicio4/ ./exercicio4/
COPY exercicio5/ ./exercicio5/
COPY scripts/ ./scripts/
COPY scripts/run_exercises.py .

CMD ["python", "run_exercises.py"]