"""
E2E smoke query: read taxi_db.trips_cleaned via Spark + Hive catalog.
Invoked by apps/ingest/03_e2e_test.sh Step 6.

Spark 4 spark-submit does not accept '-' for stdin; this must be a real .py file.
"""

from pyspark.sql import SparkSession


def main() -> None:
    spark = (
        SparkSession.builder.appName("E2ESmoke")
        .enableHiveSupport()
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE DATABASE IF NOT EXISTS taxi_db")
    spark.sql("MSCK REPAIR TABLE taxi_db.trips_cleaned")
    row = spark.sql(
        """
        SELECT COUNT(*) AS total,
               ROUND(AVG(fare_amount), 2) AS avg_fare,
               ROUND(AVG(trip_distance), 3) AS avg_dist
        FROM taxi_db.trips_cleaned
        """
    ).first()
    print(
        f"  total={row['total']:,}  "
        f"avg_fare=${row['avg_fare']}  "
        f"avg_dist={row['avg_dist']} mi"
    )
    spark.stop()


if __name__ == "__main__":
    main()
