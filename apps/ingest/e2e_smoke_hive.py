"""
E2E smoke query: read bus_db.bus_waypoint_cleaned via Spark + Hive catalog.
Invoked by apps/ingest/03_e2e_test.sh Step 6.

Spark 4 spark-submit does not accept '-' for stdin; this must be a real .py file.
"""

from pyspark.sql import SparkSession


def main() -> None:
    spark = (
        SparkSession.builder.appName("E2ESmokeBus")
        .enableHiveSupport()
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE DATABASE IF NOT EXISTS bus_db")
    spark.sql("MSCK REPAIR TABLE bus_db.bus_waypoint_cleaned")
    row = spark.sql(
        """
        SELECT COUNT(*) AS total,
               COUNT(DISTINCT vehicle) AS vehicles,
               COUNT(DISTINCT route_no) AS routes,
               ROUND(AVG(speed_kmh), 2) AS avg_speed_kmh
        FROM bus_db.bus_waypoint_cleaned
        """
    ).first()
    print(
        f"  total={row['total']:,}  "
        f"vehicles={row['vehicles']:,}  "
        f"routes={row['routes']:,}  "
        f"avg_speed={row['avg_speed_kmh']} km/h"
    )
    spark.stop()


if __name__ == "__main__":
    main()
