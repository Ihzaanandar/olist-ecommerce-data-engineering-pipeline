
from pathlib import Path
import csv

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# =========================================================
# 1. PROJECT CONFIGURATION
# =========================================================

PROJECT_DIR = Path(__file__).resolve().parents[1]

RAW_DIR = PROJECT_DIR / "data" / "raw" / "olist"
PROCESSED_DIR = PROJECT_DIR / "data" / "processed"
CURATED_DIR = PROCESSED_DIR / "curated"

PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
CURATED_DIR.mkdir(parents=True, exist_ok=True)


# =========================================================
# 2. SPARK SESSION
# =========================================================

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("OlistDataTransformation")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.default.parallelism", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# =========================================================
# 3. TRANSFORMATION CONFIGURATION
# =========================================================

TABLE_CONFIG = {
    "customers": {
        "file": "olist_customers_dataset.csv",
        "casts": {},
        "renames": {},
    },

    "geolocation": {
        "file": "olist_geolocation_dataset.csv",
        "casts": {
            "geolocation_lat": "double",
            "geolocation_lng": "double",
        },
        "renames": {},
    },

    "order_items": {
        "file": "olist_order_items_dataset.csv",
        "casts": {
            "order_item_id": "int",
            "shipping_limit_date": "timestamp",
            "price": "decimal(12,2)",
            "freight_value": "decimal(12,2)",
        },
        "renames": {},
    },

    "order_payments": {
        "file": "olist_order_payments_dataset.csv",
        "casts": {
            "payment_sequential": "int",
            "payment_installments": "int",
            "payment_value": "decimal(12,2)",
        },
        "renames": {},
    },

    "order_reviews": {
        "file": "olist_order_reviews_dataset.csv",
        "casts": {
            "review_score": "int",
            "review_creation_date": "timestamp",
            "review_answer_timestamp": "timestamp",
        },
        "renames": {},
    },

    "orders": {
        "file": "olist_orders_dataset.csv",
        "casts": {
            "order_purchase_timestamp": "timestamp",
            "order_approved_at": "timestamp",
            "order_delivered_carrier_date": "timestamp",
            "order_delivered_customer_date": "timestamp",
            "order_estimated_delivery_date": "timestamp",
        },
        "renames": {},
    },

    "products": {
        "file": "olist_products_dataset.csv",
        "casts": {
            "product_name_lenght": "int",
            "product_description_lenght": "int",
            "product_photos_qty": "int",
            "product_weight_g": "int",
            "product_length_cm": "int",
            "product_height_cm": "int",
            "product_width_cm": "int",
        },
        "renames": {
            "product_name_lenght": "product_name_length",
            "product_description_lenght": "product_description_length",
        },
    },

    "sellers": {
        "file": "olist_sellers_dataset.csv",
        "casts": {},
        "renames": {},
    },

    "category_translation": {
        "file": "product_category_name_translation.csv",
        "casts": {},
        "renames": {},
    },
}


# =========================================================
# 4. READ RAW CSV
# =========================================================

def read_raw_csv(filename):
    file_path = RAW_DIR / filename

    if not file_path.exists():
        raise FileNotFoundError(
            f"Dataset tidak ditemukan: {file_path}"
        )

    reader = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("mode", "PERMISSIVE")
        .option("encoding", "UTF-8")
    )

    # Menangani embedded newlines pada file reviews
    if filename == "olist_order_reviews_dataset.csv":
        reader = (
            reader
            .option("multiLine", True)
            .option("escape", '"')
        )

    return reader.csv(str(file_path))


# =========================================================
# 5. TEXT CLEANING
# =========================================================

def clean_text(df):
    """
    Menghapus spasi di awal dan akhir teks.
    Mengubah string kosong menjadi NULL.
    Tidak menghapus baris.
    """

    for column_name in df.columns:
        df = df.withColumn(
            column_name,
            F.when(
                F.trim(F.col(column_name)) == "",
                F.lit(None).cast("string")
            ).otherwise(
                F.trim(F.col(column_name))
            )
        )

    return df


# =========================================================
# 6. TYPE CONVERSION
# =========================================================

def apply_type_conversion(df, casts):
    """
    Mengubah tipe data dan mencatat nilai
    yang gagal dikonversi.
    """

    invalid_flags = []

    for column_name, target_type in casts.items():

        source_column = F.col(column_name)

        if target_type == "timestamp":
            converted_column = F.try_to_timestamp(
                source_column
            )
        else:
            converted_column = F.expr(
                f"try_cast(`{column_name}` AS {target_type})"
            )

        flag_name = f"__invalid_cast_{column_name}"

        df = df.withColumn(
            flag_name,
            F.when(
                source_column.isNotNull()
                & converted_column.isNull(),
                1
            ).otherwise(0)
        )

        df = df.withColumn(
            column_name,
            converted_column
        )

        invalid_flags.append(flag_name)

    # Menghitung seluruh conversion errors
    invalid_summary = {}

    if invalid_flags:
        expressions = [
            F.sum(F.col(flag)).alias(flag)
            for flag in invalid_flags
        ]

        result = df.agg(*expressions).first().asDict()

        invalid_summary = {
            flag.replace("__invalid_cast_", ""):
                int(result[flag] or 0)
            for flag in invalid_flags
        }

        df = df.drop(*invalid_flags)

    return df, invalid_summary


# =========================================================
# 7. TRANSFORM EACH DATASET
# =========================================================

def transform_dataset(table_name, config):

    filename = config["file"]

    print("\n" + "=" * 65)
    print(f"TRANSFORMING: {table_name}")
    print("=" * 65)

    # Extract
    df = read_raw_csv(filename)

    # Cleaning
    df = clean_text(df)

    # Type conversion
    df, invalid_summary = apply_type_conversion(
        df,
        config["casts"]
    )

    # Rename inconsistent column names
    for old_name, new_name in config["renames"].items():
        df = df.withColumnRenamed(old_name, new_name)

    # Count rows before loading
    source_rows = df.count()
    column_count = len(df.columns)

    print(f"Source rows : {source_rows:,}")
    print(f"Columns     : {column_count}")

    # Display resulting schema
    print("\n[TRANSFORMED SCHEMA]")
    df.printSchema()

    # Load as Parquet
    output_path = CURATED_DIR / table_name

    (
        df.write
        .mode("overwrite")
        .parquet(str(output_path))
    )

    # Validate saved Parquet
    parquet_df = spark.read.parquet(str(output_path))
    output_rows = parquet_df.count()

    row_count_match = source_rows == output_rows

    print(f"\nOutput rows : {output_rows:,}")
    print(f"Row count match: {row_count_match}")

    # Report conversion issues
    for column_name, invalid_count in invalid_summary.items():
        print(
            f"Invalid conversion - {column_name}: "
            f"{invalid_count:,}"
        )

    if not row_count_match:
        raise RuntimeError(
            f"Row count mismatch pada tabel {table_name}"
        )

    return {
        "source_file": filename,
        "target_table": table_name,
        "source_rows": source_rows,
        "output_rows": output_rows,
        "column_count": column_count,
        "row_count_match": row_count_match,
        "invalid_cast_values": sum(
            invalid_summary.values()
        ),
    }, invalid_summary


# =========================================================
# 8. MAIN PIPELINE
# =========================================================

def main():

    print("=" * 65)
    print("OLIST E-COMMERCE DATA TRANSFORMATION")
    print(f"Dataset count: {len(TABLE_CONFIG)}")
    print("=" * 65)

    transformation_reports = []
    cast_issue_reports = []

    for table_name, config in TABLE_CONFIG.items():

        report, invalid_summary = transform_dataset(
            table_name,
            config
        )

        transformation_reports.append(report)

        for column_name, invalid_count in invalid_summary.items():
            if invalid_count > 0:
                cast_issue_reports.append({
                    "table": table_name,
                    "column": column_name,
                    "invalid_values": invalid_count,
                })

    # Save transformation summary
    summary_file = (
        PROCESSED_DIR / "transformation_summary.csv"
    )

    with summary_file.open(
        "w", newline="", encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=[
                "source_file",
                "target_table",
                "source_rows",
                "output_rows",
                "column_count",
                "row_count_match",
                "invalid_cast_values",
            ]
        )

        writer.writeheader()
        writer.writerows(transformation_reports)

    # Save cast issue summary
    issues_file = (
        PROCESSED_DIR / "transformation_cast_issues.csv"
    )

    with issues_file.open(
        "w", newline="", encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=[
                "table",
                "column",
                "invalid_values",
            ]
        )

        writer.writeheader()
        writer.writerows(cast_issue_reports)

    total_source_rows = sum(
        item["source_rows"]
        for item in transformation_reports
    )

    total_output_rows = sum(
        item["output_rows"]
        for item in transformation_reports
    )

    print("\n" + "=" * 65)
    print("TRANSFORMATION COMPLETED")
    print("=" * 65)

    print(f"Tables processed : {len(transformation_reports)}")
    print(f"Total source rows: {total_source_rows:,}")
    print(f"Total output rows: {total_output_rows:,}")
    print(f"Curated folder   : {CURATED_DIR}")
    print(f"Summary report   : {summary_file}")
    print(f"Cast issues      : {issues_file}")


if __name__ == "__main__":
    try:
        main()
    finally:
        spark.stop()
