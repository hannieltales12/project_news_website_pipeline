# Imagem oficial do Airflow
FROM apache/airflow:2.9.3-python3.11

# -----------------------------
# ROOT: instalar dependências do SO
# -----------------------------
USER root

# Java 17 (compatível com Spark 3.5.x)
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        curl \
        ca-certificates && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# -----------------------------
# Copiar requirements
# -----------------------------
COPY requirements.txt /requirements.txt

# -----------------------------
# USER airflow: instalar pacotes python
# -----------------------------
USER airflow

RUN pip install --no-cache-dir --break-system-packages -r /requirements.txt


WORKDIR /opt/airflow
