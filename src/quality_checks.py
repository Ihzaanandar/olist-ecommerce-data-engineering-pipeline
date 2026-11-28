
from pathlib import Path
import csv

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_DIR / "data" / "raw" / "olist"
OUTPUT_DIR = PROJECT_DIR / "data" / "processed"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("OlistDataQualityChecks")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

def read_csv(filename):
    path = DATA_DIR / filename

    if not path.exists():
        raise FileNotFoundError(
            f"File tidak ditemukan: {path}"
        )

    reader = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
    )

    if filename == "olist_order_reviews_dataset.csv":
        reader = (
            reader
            .option("multiLine", True)
            .option("escape", '"')
        )

    return reader.csv(str(path))


def is_empty(column_name):
    value = F.col(column_name).cast("string")
    return value.isNull() | (F.trim(value) == "")


def check_unique_key(df, table_name, key_columns):
    invalid_condition = None

    for column_name in key_columns:
        condition = is_empty(column_name)
        invalid_condition = (
            condition if invalid_condition is None
            else invalid_condition | condition
        )

    null_rows = df.filter(invalid_condition).count()
    valid_df = df.filter(~invalid_condition)

    duplicates = (
        valid_df.groupBy(*key_columns)
        .count()
        .filter(F.col("count") > 1)
    )

    duplicate_groups = duplicates.count()

    duplicate_excess = (
        duplicates
        .agg(F.sum(F.col("count") - 1))
        .first()[0] or 0
    )

    key_name = ", ".join(key_columns)

    print(f"\n[PRIMARY KEY] {table_name}: {key_name}")
    print(f"Baris dengan key kosong : {null_rows:,}")
    print(f"Grup key duplikat       : {duplicate_groups:,}")
    print(f"Baris duplikat berlebih : {duplicate_excess:,}")

    return [
        {
            "check_type": "primary_key",
            "table": table_name,
            "columns": key_name,
            "issue": "null_key_rows",
            "count": null_rows
        },
        {
            "check_type": "primary_key",
            "table": table_name,
            "columns": key_name,
            "issue": "duplicate_key_groups",
            "count": duplicate_groups
        },
        {
            "check_type": "primary_key",
            "table": table_name,
            "columns": key_name,
            "issue": "duplicate_excess_rows",
            "count": duplicate_excess
        }
    ]


def check_foreign_key(
    child_df,
    child_table,
    child_column,
    parent_df,
    parent_table,
    parent_column
):
    child_valid = child_df.filter(
        ~is_empty(child_column)
    )

    parent_keys = (
        parent_df.select(
            F.col(parent_column).alias("_parent_key")
        )
        .dropDuplicates()
    )

    orphan_rows = (
        child_valid.join(
            parent_keys,
            child_valid[child_column] == parent_keys["_parent_key"],
            "left_anti"
        )
        .count()
    )

    print(
        f"\n[FOREIGN KEY] "
        f"{child_table}.{child_column} -> "
        f"{parent_table}.{parent_column}"
    )
    print(f"Baris tanpa pasangan: {orphan_rows:,}")

    return {
        "check_type": "foreign_key",
        "table": child_table,
        "columns": child_column,
        "issue": f"orphan_rows_to_{parent_table}",
        "count": orphan_rows
    }


def main():
    customers = read_csv("olist_customers_dataset.csv")
    orders = read_csv("olist_orders_dataset.csv")
    items = read_csv("olist_order_items_dataset.csv")
    payments = read_csv("olist_order_payments_dataset.csv")
    reviews = read_csv("olist_order_reviews_dataset.csv")
    products = read_csv("olist_products_dataset.csv")
    sellers = read_csv("olist_sellers_dataset.csv")
    translations = read_csv(
        "product_category_name_translation.csv"
    )

    report = []

    # Primary key checks
    unique_checks = [
        (customers, "customers", ["customer_id"]),
        (orders, "orders", ["order_id"]),
        (
            items,
            "order_items",
            ["order_id", "order_item_id"]
        ),
        (
            payments,
            "order_payments",
            ["order_id", "payment_sequential"]
        ),
        (reviews, "order_reviews", ["review_id", "order_id"]),
        (products, "products", ["product_id"]),
        (sellers, "sellers", ["seller_id"]),
        (
            translations,
            "category_translation",
            ["product_category_name"]
        )
    ]

    for df, table_name, keys in unique_checks:
        report.extend(
            check_unique_key(df, table_name, keys)
        )

    # Foreign key checks
    foreign_checks = [
        (
            orders, "orders", "customer_id",
            customers, "customers", "customer_id"
        ),
        (
            items, "order_items", "order_id",
            orders, "orders", "order_id"
        ),
        (
            items, "order_items", "product_id",
            products, "products", "product_id"
        ),
        (
            items, "order_items", "seller_id",
            sellers, "sellers", "seller_id"
        ),
        (
            payments, "order_payments", "order_id",
            orders, "orders", "order_id"
        ),
        (
            reviews, "order_reviews", "order_id",
            orders, "orders", "order_id"
        )
    ]

    for (
        child_df, child_table, child_column,
        parent_df, parent_table, parent_column
    ) in foreign_checks:

        report.append(
            check_foreign_key(
                child_df,
                child_table,
                child_column,
                parent_df,
                parent_table,
                parent_column
            )
        )

    # Save quality report
    output_file = OUTPUT_DIR / "quality_checks_summary.csv"

    with output_file.open(
        "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "check_type",
                "table",
                "columns",
                "issue",
                "count"
            ]
        )

        writer.writeheader()
        writer.writerows(report)

    print("\n" + "=" * 60)
    print("DATA QUALITY CHECKS SELESAI")
    print(f"Total pemeriksaan: {len(report)}")
    print(f"Laporan: {output_file}")
    print("=" * 60)


if __name__ == "__main__":
    try:
        main()
    finally:
        spark.stop()
