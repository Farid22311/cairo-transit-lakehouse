# Airflow 3 image + Java (for Spark) + the project's Python deps.
# Java is copied from the official Temurin image instead of apt-get, so the build
# doesn't depend on Debian mirrors (plain-HTTP mirrors are blocked on some networks).
FROM eclipse-temurin:17-jre AS java

FROM apache/airflow:3.1.8-python3.12
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
