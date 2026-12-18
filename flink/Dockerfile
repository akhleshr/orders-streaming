# Flink + Python (PyFlink) image for local runs.
FROM flink:1.20

# Python, plus what's needed to compile pemja (a PyFlink dependency with no ready-made
# wheel for ARM/Apple Silicon): a C compiler, Python headers and the JDK headers.
# The Flink image only has a Java runtime (JRE), so we add the matching JDK.
RUN apt-get update && \
    apt-get install -y --no-install-recommends python3 python3-pip python3-dev build-essential && \
    JAVA_MAJOR=$(java -version 2>&1 | head -1 | sed -E 's/[^"]*"([0-9]+).*/\1/') && \
    echo "Flink runs Java ${JAVA_MAJOR}; installing the matching JDK" && \
    apt-get install -y --no-install-recommends openjdk-${JAVA_MAJOR}-jdk-headless && \
    ln -sf /usr/bin/python3 /usr/bin/python && \
    rm -rf /var/lib/apt/lists/*

# Point JAVA_HOME at the JDK only for this install step; Flink itself keeps using its own Java.
RUN JDK_HOME=$(dirname $(dirname $(readlink -f $(which javac)))) && \
    echo "Building PyFlink with JDK at ${JDK_HOME}" && \
    JAVA_HOME=${JDK_HOME} pip3 install --no-cache-dir apache-flink==1.20.0

# Checkpoint folder owned by the flink user (a new Docker volume copies this ownership)
RUN mkdir -p /tmp/flink-checkpoints && chown -R flink:flink /tmp/flink-checkpoints

# Java connectors (Python Flink runs on Java underneath). --chmod so the flink user can read them.
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar /opt/flink/lib/
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.3.0-1.20/flink-connector-jdbc-3.3.0-1.20.jar /opt/flink/lib/
ADD --chmod=644 https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar /opt/flink/lib/
