# Handover Report — Ride-sharing & Traffic Analytics (CO5173)

**Mục đích:** Tổng hợp kiến trúc dữ liệu, quyết định kỹ thuật và vận hành để bàn giao cho thành viên / khóa sau.

**Stack:** Docker (HDFS Namenode/Datanode, Hive **2.3.2** Metastore + HiveServer2, Postgres metastore DB, **Spark 4.0.2**).

---

## 1. Tóm tắt luồng dữ liệu (Week 2)

| Bước | Thành phần | Mô tả ngắn |
|------|------------|------------|
| Upload | `apps/ingest/01_upload_raw_to_hdfs.sh` | Đưa Parquet TLC lên `hdfs:///taxi/raw/trips/`, CSV zone lên `hdfs:///taxi/raw/taxi_zone_lookup.csv` |
| Schema | `ddl/init_schema.sh` → `create_tables.hql` + `create_views.hql` | Tạo DB `taxi_db`, bảng EXTERNAL, view |
| Ingest | `apps/ingest/02_ingest.py` | Đọc raw bằng **Spark**, ghi `taxi_zone`, `trip`, `fare`, `payment`; `MSCK REPAIR` partition `trip` |
| Denorm | `apps/ingest/02b_denormalize.py` | Đọc `v_trip_full` → staging `/taxi/staging` |
| Clean | `apps/batch/00_data_cleaning.py` | Chuẩn hóa, ghi `/taxi/cleaned` (partition `year`,`month`), chuyển datetime sang **Unix microseconds** trước khi ghi Parquet |
| DQ | `apps/quality/data_validation.py` | Kiểm tra + append `taxi_db.dq_summary` |
| EDA | `apps/quality/eda.py` | Thống kê, ghi tóm tắt ra `/taxi/eda` |
| E2E | `apps/ingest/03_e2e_test.sh` | Chạy tuần tự ingest → denorm → clean → validate → smoke Hive |

**Reset dữ liệu test (tránh duplicate / lệch schema):** `bash ddl/clear_test_data.sh` (mặc định **giữ** `/taxi/raw`; tùy chọn `--wipe-raw`).

---

## 2. Bố cục HDFS (quan trọng)

| Đường dẫn | Nội dung |
|-----------|----------|
| `/taxi/raw/trips/` | **Chỉ** file Parquet yellow taxi (Hive **không** đăng ký bảng ở đây) |
| `/taxi/raw/taxi_zone_lookup.csv` | CSV zone — **không** đặt chung thư mục với Parquet của bất kỳ bảng Hive “scan whole folder” nào |
| `/taxi/core/{taxi_zone,trip,fare,payment}/` | Output ingest |
| `/taxi/staging/` | Output 02b |
| `/taxi/cleaned/` | Output cleaning |
| `/taxi/dq/summary/` | Metrics DQ (append) |
| `/taxi/eda/` | Output EDA |

---

## 3. Quyết định schema Hive ↔ Spark Parquet (Hive 2)

Hive 2.3 + Parquet do Spark 4 ghi **dễ lệch kiểu**. Đã chuẩn hóa như sau:

### 3.1 Thời gian (datetime)

- Trong metastore (`trip`, `trips_cleaned`, …): **`BIGINT` = Unix epoch microseconds**.
- Spark ingest ghi timestamp từ raw → sau các bước, **cleaning** dùng `unix_micros()` trước `write_parquet` cho `trips_cleaned` để khớp BIGINT.
- **View** `v_trip_full`, `v_trips_cleaned`: đổi sang `TIMESTAMP` cho SQL/DBeaver bằng  
  `CAST(FROM_UNIXTIME(CAST(col AS BIGINT) / 1000000 AS BIGINT) AS TIMESTAMP)`  
  (Hive 2.3 **không** parse được `div()` trong view — dùng `/` + `CAST`, không dùng `div()`.)

### 3.2 Tiền tệ (`fare`, `payment`)

- Metastore: **`DOUBLE`** (không dùng `DECIMAL` cho các cột tiền trong bảng này).
- `02_ingest.py`: `.cast("double")` cho các cột tiền → tránh `ParquetDecodingException` khi query từ Hive.

### 3.3 Cờ phân tích (`trips_cleaned`)

- `is_cash`, `is_no_tip`: **`INT`** (0/1), Spark ghi `.cast("int")` — tránh BOOLEAN Parquet + Hive 2.

### 3.4 `dq_summary`

- `run_timestamp`: **`BIGINT`** microseconds trong DDL.
- `PipelineMetrics.persist()` trong `apps/pipeline/pipeline_utils.py` ghi **LongType** (micros), không dùng `TimestampType` → tránh lỗi `insertInto` cast.

### 3.5 Raw TLC — **không** có bảng Hive `yellow_trips_raw`

- Parquet TLC thường có metadata `codec: null`; reader Parquet của Hive 2 báo lỗi *Required field 'codec' was not present*.
- **Không cần sửa file raw:** ingest chỉ dùng `spark.read.parquet(RAW_PATH)`.
- Xem raw trong Spark:  
  `spark.read.parquet("hdfs://namenode:9000/taxi/raw/trips").show(5)`  
- Nếu metastore còn sót bảng cũ: `DROP TABLE IF EXISTS taxi_db.yellow_trips_raw;`

---

## 4. File DDL / script chính

| File | Vai trò |
|------|---------|
| `ddl/create_tables.hql` | Định nghĩa bảng EXTERNAL + partition; comment legacy ALTER ở cuối (FLOAT→DOUBLE) nếu cần migration thủ công |
| `ddl/create_views.hql` | `v_trip_full`, `v_hourly_zone_demand`, `v_zone_daily_revenue`, `v_trips_cleaned` |
| `ddl/init_schema.sh` | mkdir HDFS, copy HQL vào container, `CREATE DATABASE`, chạy 2 file HQL |
| `ddl/clear_test_data.sh` | `hdfs dfs -rm` pipeline paths, `DROP DATABASE taxi_db CASCADE`, gọi lại `init_schema.sh` |

---

## 5. Cấu hình Spark / Hive

- `conf/spark-defaults.conf` — master, executor, `spark.sql.catalogImplementation=hive`, metastore URI, v.v.
- `conf/hive-site.xml` — mount vào Spark + HiveServer2 (metastore thrift, warehouse dir).
- **Không** dùng `spark.sql.parquet.outputTimestampType=INT96` trong repo hiện tại; hướng xử lý chính là **BIGINT micros** + view.

---

## 6. DBeaver / HiveServer2 (JDBC)

- Kết nối: `jdbc:hive2://localhost:10000/taxi_db` (port map từ `docker-compose.yml`).
- Có thể gặp **Broken pipe** khi expand **Tables** (metadata JDBC) — vẫn query được bằng **SQL Editor** (`SHOW TABLES`, `SELECT`).
- Để xem datetime dễ đọc: ưu tiên **`v_trip_full`**, **`v_trips_cleaned`** thay vì bảng gốc (cột thời gian là số µs).

---

## 7. Tài liệu tham chiếu trong repo

| Tài liệu | Nội dung |
|----------|----------|
| `README.md` | Quick start, Week 2 steps (một số tên file có thể lệch thực tế — ưu tiên đối chiếu `apps/ingest/`) |
| `docs/setup-and-troubleshooting.md` | Lỗi thường gặp: ARM, metastore, DBeaver, Parquet, raw path, codec, v.v. |
| `docs/spark-hive-guide.md` | Hướng dẫn Spark + Hive (nếu có trong repo) |
| `docs/database_schema.md` | Mô tả logic schema (có thể khác chi tiết vật lý Hive đã tối ưu cho Hive 2) |

---

## 8. Checklist bàn giao cho người tiếp theo

1. [ ] `docker compose up -d`, đợi Namenode healthy.
2. [ ] `bash ddl/init_schema.sh` (hoặc sau `clear_test_data.sh`).
3. [ ] `bash apps/ingest/01_upload_raw_to_hdfs.sh ./data/raw` (Parquet + `taxi_zone_lookup.csv`).
4. [ ] `bash apps/ingest/03_e2e_test.sh` hoặc chạy từng job Spark như README.
5. [ ] DBeaver: kiểm tra `trip`, `fare`, `payment`, `v_trip_full`, `trips_cleaned` / `v_trips_cleaned`.
6. [ ] **Không** kỳ vọng query Parquet raw qua Hive; dùng Spark hoặc bảng core sau ingest.

---

## 9. Phạm vi đã gỡ / không duy trì

- Không còn `ddl/fix_metastore_parquet_types.hql` hay `ddl/repair_metastore_and_views.sh` — logic tương thích nằm trong DDL + pipeline + comment legacy trong `create_tables.hql`.
- Không đăng ký Hive cho nội dung thư mục raw Parquet (tránh lỗi codec CSV/Parquet).

---

*Báo cáo này phản ánh trạng thái repo tại thời điểm handover (Week 2 — ingestion, cleaning, validation, EDA, E2E, tương thích Hive 2 + Spark 4). Cập nhật khi đổi phiên bản Hive/Spark hoặc layout HDFS.*
