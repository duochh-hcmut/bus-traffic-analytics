# Web demo (Streamlit) — SparkSession + Hive

Web app demo chạy **trên host local** và kết nối tới **Hive Metastore/HDFS** (đang chạy trong Docker Compose) thông qua **SparkSession + Hive support**.

## Prerequisites

- `docker compose up -d`
- Đã init schema / tạo `bus_db` (theo `README.md` ở repo root, thường chạy `ddl/init_schema.sh`)

## Cài dependencies (host)

Tạo venv và cài requirements:

```bash
python3 -m venv .venv
# macOS / Linux:
source .venv/bin/activate
# Windows Git Bash:
# source .venv/Scripts/activate
pip install -r apps/web_demo/requirements-web.txt
```

## Cấu hình kết nối (host → docker)

Mặc định app dùng Spark local (`local[*]`) và trỏ metastore/HDFS qua port map.

Bạn có thể override bằng env vars:

```bash
export HIVE_DATABASE=bus_db
export SPARK_MASTER="local[*]"
export HIVE_METASTORE_URIS="thrift://localhost:9083"
export SPARK_SQL_WAREHOUSE_DIR="hdfs://localhost:9000/user/hive/warehouse"
```

## Chạy Streamlit

```bash
# macOS / Linux:
source .venv/bin/activate
# Windows Git Bash:
# source .venv/Scripts/activate
streamlit run apps/web_demo/streamlit_app.py --server.port 8501
```

Mở UI tại `http://localhost:8501`.

## Chạy bằng Docker (khuyến nghị để khỏi lỗi hostname `namenode`)

Khi chạy trong Docker network, app resolve được `namenode`, `hive-metastore` giống pipeline.

```bash
docker compose up -d --build web-demo
```

Mở UI tại `http://localhost:8501`.

## Notes

- Docker image dùng base `apache/spark:*` đã có `pyspark`, nên build chỉ cài `streamlit/pandas/plotly` (xem `requirements-web-docker.txt`) để tránh build wheel `pyspark` nặng và lỗi permission.
- Nếu bạn muốn driver connect vào Spark Standalone trong Docker (`spark://localhost:7077`), cần đảm bảo driver (host) resolve được các hostname nội bộ Docker (`namenode`, `hive-metastore`, …) hoặc đổi toàn bộ config sang `localhost:<mapped-port>`. Với demo, `local[*]` thường ổn định hơn.
- UI có đặt `LIMIT` cho preview để tránh kéo quá nhiều dữ liệu về host.
