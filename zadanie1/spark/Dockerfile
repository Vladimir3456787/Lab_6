# Многоступенчатая сборка для Spark/PySpark
FROM maven:3.8.6-eclipse-temurin-11 AS builder

# Скачивание Spark
ENV SPARK_VERSION=3.3.0
ENV HADOOP_VERSION=3.3.2

RUN apt-get update && apt-get install -y wget \
    && wget -q https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz \
    && tar -xzf spark-${SPARK_VERSION}-bin-hadoop3.tgz \
    && mv spark-${SPARK_VERSION}-bin-hadoop3 /opt/spark \
    && rm spark-${SPARK_VERSION}-bin-hadoop3.tgz \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# Финальный образ
FROM eclipse-temurin:11-jre

# Установка Python
RUN apt-get update && apt-get install -y \
    python3 \
    python3-pip \
    libgomp1 \
    && rm -rf /var/lib/apt/lists/*

# Копируем Spark из builder
COPY --from=builder /opt/spark /opt/spark

# Устанавливаем Python зависимости для Big Data
RUN pip3 install --no-cache-dir \
    pyspark==3.3.0 \
    pandas \
    numpy \
    scikit-learn \
    kafka-python \
    redis

# Настройка окружения
ENV SPARK_HOME=/opt/spark
ENV PATH=$SPARK_HOME/bin:$PATH
ENV PYSPARK_PYTHON=/usr/bin/python3
ENV PYSPARK_DRIVER_PYTHON=/usr/bin/python3
ENV JAVA_HOME=/opt/java/openjdk
ENV JAVA_OPTS="-XX:+UseContainerSupport -XX:MaxRAMPercentage=75.0 -XX:+UseG1GC -XX:MaxGCPauseMillis=50"

# Создаем рабочую директорию
WORKDIR /app

# Копируем код приложения
COPY src /app/src

# Порт для Spark UI
EXPOSE 4040 7077 8080 8081

# Команда по умолчанию
CMD ["/bin/bash"]