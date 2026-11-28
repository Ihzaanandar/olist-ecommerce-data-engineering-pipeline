
from pathlib import Path
import csv
import os

import psycopg2
from psycopg2 import sql

from pyspark.sql import SparkSession


# =========================================================
# 1. PROJECT CONFIGURATION
# =========================================================

PROJECT_DIR = Path(__file__).resolve().parents[1]

CURATED_DIR = (
    PROJECT_DIR / "data" / "processed" / "curated"
)

OUTPUT_DIR = PROJECT_DIR / "data" / "processed"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


# =========================================================
# 2. DATABASE CONFIGURATION
# =========================================================

REQUIRED_ENV = [
    "ECOMMERCE_DB_HOST",
    "ECOMMERCE_DB_PORT",
    "ECOMMERCE_DB_NAME",
    "ECOMMERCE_DB_USER",
    "ECOMMERCE_DB_PASSWORD",
]

missing_env = [
    key for key in REQUIRED_ENV
    if not os.getenv(key)
]

if missing_env:
    raise EnvironmentError(
        f"Environment variable belum tersedia: {missing_env}"
    )

DB_HOST = os.environ["ECOMMERCE_DB_HOST"]
DB_PORT = int(os.environ["ECOMMERCE_DB_PORT"])
DB_NAME = os.environ["ECOMMERCE_DB_NAME"]
DB_USER = os.environ["ECOMMERCE_DB_USER"]
DB_PASSWORD = os.environ["ECOMMERCE_DB_PASSWORD"]

JDBC_URL = (
    f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/{DB_NAME}"
)

JDBC_DRIVER = "org.postgresql.Driver"
JDBC_PACKAGE = "org.postgresql:postgresql:42.7.15"


# =========================================================
# 3. TABLE CONFIGURATION
# =========================================================

TABLES = [
    "customers",
    "geolocation",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
    "products",
    "sellers",
    "category_translation",
]

SCHEMA = "staging"

BATCH_SIZE = 5000
NUM_PARTITIONS = 2


# =========================================================
# 4. CREATE SPARK SESSION
# =========================================================

def create_spark_session():

    return (
        SparkSession.builder
        .master("local[2]")
        .appName("OlistPostgreSQLLoader")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", JDBC_PACKAGE)
        .getOrCreate()
    )


# =========================================================
# 5. POSTGRESQL CONNECTION
# =========================================================

def get_db_connection():

    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        connect_timeout=10,
    )


# =========================================================
# 6. PREPARE AND VALIDATE PARQUET
# =========================================================

def prepare_datasets(spark):

    print("\n" + "=" * 65)
    print("CHECKING CURATED PARQUET DATASETS")
    print("=" * 65)

    datasets = {}

    for table_name in TABLES:

        parquet_path = CURATED_DIR / table_name

        if not parquet_path.exists():
            raise FileNotFoundError(
                f"Parquet tidak ditemukan: {parquet_path}"
            )

        df = spark.read.parquet(str(parquet_path))

        row_count = df.count()

        if not df.columns:
            raise ValueError(
                f"Tidak ada kolom pada dataset {table_name}"
            )

        datasets[table_name] = {
            "dataframe": df,
            "row_count": row_count,
            "columns": df.columns,
        }

        print(
            f"{table_name:<25} "
            f"{row_count:>12,} rows "
            f"{len(df.columns):>4} columns"
        )

    print("\nSemua dataset Parquet berhasil diperiksa.")

    return datasets


# =========================================================
# 7. VALIDATE POSTGRESQL TABLES
# =========================================================

def validate_staging_tables(datasets):

    print("\n" + "=" * 65)
    print("VALIDATING POSTGRESQL STAGING TABLES")
    print("=" * 65)

    with get_db_connection() as conn:
        with conn.cursor() as cursor:

            for table_name in TABLES:

                cursor.execute(
                    """
                    SELECT column_name
                    FROM information_schema.columns
                    WHERE table_schema = %s
                      AND table_name = %s
                    ORDER BY ordinal_position
                    """,
                    (SCHEMA, table_name),
                )

                db_columns = [
                    row[0] for row in cursor.fetchall()
                ]

                if not db_columns:
                    raise RuntimeError(
                        f"Tabel {SCHEMA}.{table_name} "
                        "tidak ditemukan."
                    )

                parquet_columns = datasets[
                    table_name
                ]["columns"]

                if db_columns != parquet_columns:
                    raise RuntimeError(
                        f"Struktur kolom tidak cocok: {table_name}\n"
                        f"Parquet : {parquet_columns}\n"
                        f"Postgres: {db_columns}"
                    )

                print(
                    f"[OK] {SCHEMA}.{table_name}"
                )


# =========================================================
# 8. FULL REFRESH STAGING TABLES
# =========================================================

def truncate_staging_tables():

    print("\n" + "=" * 65)
    print("TRUNCATING STAGING TABLES")
    print("=" * 65)

    table_identifiers = sql.SQL(", ").join(
        [
            sql.SQL("{}.{}").format(
                sql.Identifier(SCHEMA),
                sql.Identifier(table_name),
            )
            for table_name in TABLES
        ]
    )

    with get_db_connection() as conn:
        with conn.cursor() as cursor:

            cursor.execute(
                sql.SQL("TRUNCATE TABLE {}").format(
                    table_identifiers
                )
            )

    print("Semua tabel staging berhasil dikosongkan.")


# =========================================================
# 9. LOAD DATA USING JDBC
# =========================================================

def load_table(table_name, df):

    print("\n" + "=" * 65)
    print(f"LOADING: {SCHEMA}.{table_name}")
    print("=" * 65)

    # Geolocation memiliki lebih dari satu juta baris.
    # Dua partisi membantu membatasi koneksi JDBC paralel.
    if table_name == "geolocation":
        df = df.repartition(NUM_PARTITIONS)

    (
        df.write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", f"{SCHEMA}.{table_name}")
        .option("user", DB_USER)
        .option("password", DB_PASSWORD)
        .option("driver", JDBC_DRIVER)
        .option("batchsize", str(BATCH_SIZE))
        .option("numPartitions", str(NUM_PARTITIONS))
        .option("isolationLevel", "READ_COMMITTED")
        .mode("append")
        .save()
    )

    print(f"Loading selesai: {table_name}")


# =========================================================
# 10. VERIFY POSTGRESQL ROW COUNTS
# =========================================================

def get_postgres_row_count(table_name):

    query = sql.SQL(
        "SELECT COUNT(*) FROM {}.{}"
    ).format(
        sql.Identifier(SCHEMA),
        sql.Identifier(table_name),
    )

    with get_db_connection() as conn:
        with conn.cursor() as cursor:

            cursor.execute(query)

            return cursor.fetchone()[0]


# =========================================================
# 11. SAVE LOAD REPORT
# =========================================================

def save_load_report(reports):

    report_file = (
        OUTPUT_DIR / "load_summary.csv"
    )

    with report_file.open(
        "w",
        newline="",
        encoding="utf-8",
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=[
                "table_name",
                "parquet_rows",
                "postgres_rows",
                "row_count_match",
            ],
        )

        writer.writeheader()
        writer.writerows(reports)

    return report_file


# =========================================================
# 12. MAIN PROCESS
# =========================================================

def main():

    print("=" * 65)
    print("OLIST PARQUET TO POSTGRESQL LOADING")
    print("=" * 65)

    spark = create_spark_session()

    try:

        # Step 1: Read and validate Parquet files
        datasets = prepare_datasets(spark)

        # Step 2: Validate PostgreSQL connection and structure
        validate_staging_tables(datasets)

        # Step 3: Empty staging tables for full refresh
        truncate_staging_tables()

        reports = []

        # Step 4: Load each Parquet dataset
        for table_name in TABLES:

            df = datasets[table_name]["dataframe"]

            parquet_rows = datasets[
                table_name
            ]["row_count"]

            load_table(table_name, df)

            # Step 5: Validate PostgreSQL row count
            postgres_rows = get_postgres_row_count(
                table_name
            )

            row_count_match = (
                parquet_rows == postgres_rows
            )

            print(
                f"Parquet rows  : {parquet_rows:,}\n"
                f"Postgres rows : {postgres_rows:,}\n"
                f"Match         : {row_count_match}"
            )

            reports.append({
                "table_name": table_name,
                "parquet_rows": parquet_rows,
                "postgres_rows": postgres_rows,
                "row_count_match": row_count_match,
            })

            if not row_count_match:
                raise RuntimeError(
                    f"Jumlah baris tidak cocok: {table_name}"
                )

        # Step 6: Save report
        report_file = save_load_report(reports)

        total_rows = sum(
            report["postgres_rows"]
            for report in reports
        )

        print("\n" + "=" * 65)
        print("POSTGRESQL LOADING COMPLETED")
        print("=" * 65)

        print(f"Tables loaded : {len(reports)}")
        print(f"Total rows    : {total_rows:,}")
        print(f"Load report   : {report_file}")

        print("\nAll staging tables validated successfully.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
