FROM apache/spark:4.0.2-scala2.13-java17-python3-r-ubuntu

WORKDIR /opt/spark/apps

# Install python deps for the Streamlit demo
COPY apps/web_demo/requirements-web-docker.txt /tmp/requirements-web-docker.txt
COPY --chmod=755 apps/web_demo/entrypoint.sh /opt/web-demo-entrypoint.sh

# Base image may run with HOME=/nonexistent; ensure pip has a writable home.
ENV HOME=/tmp

# Use root for installs during build, then run as image default user at runtime.
USER root
RUN python3 -m pip install --no-cache-dir -r /tmp/requirements-web-docker.txt
RUN python3 - <<'PY'
import urllib.request
from pathlib import Path

url = "https://repo1.maven.org/maven2/org/apache/hive/hive-jdbc/2.3.9/hive-jdbc-2.3.9-standalone.jar"
out = Path("/opt/spark/jars/hive-jdbc-standalone.jar")
out.parent.mkdir(parents=True, exist_ok=True)
with urllib.request.urlopen(url) as resp, out.open("wb") as f:
    f.write(resp.read())
print(f"Downloaded {url} -> {out} ({out.stat().st_size} bytes)")
PY
USER 185

# Streamlit defaults; can be overridden in docker-compose env
ENV HIVE_DATABASE=taxi_db
ENV SPARK_MASTER=local[*]
ENV HIVE_METASTORE_URIS=thrift://hive-metastore:9083
ENV SPARK_SQL_WAREHOUSE_DIR=hdfs://namenode:9000/user/hive/warehouse
ENV HIVE_JDBC_URL=jdbc:hive2://hiveserver:10000/default
ENV HIVE_JDBC_USER=root
ENV HIVE_JDBC_DRIVER=org.apache.hive.jdbc.HiveDriver
ENV HIVE_JDBC_JAR=/opt/spark/jars/hive-jdbc-standalone.jar

EXPOSE 8501

CMD ["/opt/web-demo-entrypoint.sh"]

