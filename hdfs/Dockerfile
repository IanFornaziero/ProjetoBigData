FROM eclipse-temurin:11-jdk-jammy
ARG HADOOP_VERSION=3.3.6
ARG SPARK_VERSION=3.5.7
ENV HADOOP_HOME=/opt/hadoop SPARK_HOME=/opt/spark HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
ENV PATH=/opt/hadoop/bin:/opt/hadoop/sbin:/opt/spark/bin:$PATH
ENV HADOOP_LOG_DIR=/tmp/hadoop-logs HADOOP_PID_DIR=/tmp/hadoop-pids
RUN apt-get update && apt-get install -y --no-install-recommends python3 python3-pip curl ca-certificates procps bash tini && rm -rf /var/lib/apt/lists/*
COPY instalar.py /tmp/instalar.py
RUN python3 /tmp/instalar.py hadoop ${HADOOP_VERSION} && python3 /tmp/instalar.py spark ${SPARK_VERSION}
RUN pip3 install --no-cache-dir 'requests>=2.32,<3' 'beautifulsoup4>=4.12,<5' 'pyarrow>=17,<27'
RUN useradd -m -u 10000 hadoop && mkdir -p /hadoop/name /hadoop/data /tmp/hadoop-logs /tmp/hadoop-pids && chown -R hadoop:hadoop /hadoop /opt/hadoop /tmp/hadoop-logs /tmp/hadoop-pids
COPY entrypoint.py /opt/entrypoint.py
ENTRYPOINT ["/usr/bin/tini", "--", "python3", "/opt/entrypoint.py"]
