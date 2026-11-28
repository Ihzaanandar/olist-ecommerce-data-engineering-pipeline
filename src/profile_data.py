
from pathlib import Path
import csv

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# =========================================================
# 1. PATH KONFIGURASI
# =========================================================

PROJECT_DIR = Path(__file__).resolve().parents[1]

DATA_DIR = PROJECT_DIR / "data" / "raw" / "olist"
OUTPUT_DIR = PROJECT_DIR / "data" / "processed"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


# =========================================================
# 2. MEMBUAT SPARK SESSION
# =========================================================

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("OlistDataProfiling")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.default.parallelism", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# =========================================================
# 3. PROSES DATA PROFILING
# =========================================================

def profile_dataset(file_path: Path):
    print("\n" + "=" * 65)
    print(f"DATASET: {file_path.name}")
    print("=" * 65)

    # Membaca CSV menggunakan Spark
    reader = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .option("mode", "PERMISSIVE")
    )

    # Review CSV memiliki kemungkinan embedded newlines
    if file_path.name == "olist_order_reviews_dataset.csv":
        reader = (
            reader
            .option("multiLine", True)
            .option("escape", '"')
        )

    df = reader.csv(str(file_path))

    columns = df.columns

    # Menampilkan struktur kolom dan tipe data
    print("\n[SCHEMA]")
    df.printSchema()

    # Menghitung jumlah baris dan missing values
    expressions = [
        F.count(F.lit(1)).alias("_row_count")
    ]

    for index, column_name in enumerate(columns):
        missing_expression = F.when(
            F.col(column_name).isNull()
            | (F.trim(F.col(column_name).cast("string")) == ""),
            1
        ).otherwise(0)

        expressions.append(
            F.sum(missing_expression).alias(f"_missing_{index}")
        )

    result = df.agg(*expressions).first()

    row_count = result["_row_count"]
    column_count = len(columns)

    print("\n[DATASET SUMMARY]")
    print(f"Nama file      : {file_path.name}")
    print(f"Jumlah baris   : {row_count:,}")
    print(f"Jumlah kolom   : {column_count}")

    dataset_summary = {
        "dataset": file_path.name,
        "row_count": row_count,
        "column_count": column_count
    }

    missing_summary = []

    print("\n[MISSING VALUES]")

    for index, column_name in enumerate(columns):
        missing_count = result[f"_missing_{index}"] or 0

        missing_percentage = (
            missing_count / row_count * 100
            if row_count > 0 else 0
        )

        print(
            f"{column_name}: "
            f"{missing_count:,} "
            f"({missing_percentage:.2f}%)"
        )

        missing_summary.append({
            "dataset": file_path.name,
            "column": column_name,
            "missing_count": missing_count,
            "missing_percentage": round(
                missing_percentage, 2
            )
        })

    return dataset_summary, missing_summary


# =========================================================
# 4. MENJALANKAN PROFILING SELURUH CSV
# =========================================================

def main():
    csv_files = sorted(DATA_DIR.glob("*.csv"))

    if not csv_files:
        raise FileNotFoundError(
            f"Tidak ditemukan file CSV di: {DATA_DIR}"
        )

    print("=" * 65)
    print("OLIST E-COMMERCE DATA PROFILING")
    print(f"Jumlah dataset ditemukan: {len(csv_files)}")
    print("=" * 65)

    all_dataset_summary = []
    all_missing_summary = []

    for file_path in csv_files:
        dataset_summary, missing_summary = profile_dataset(
            file_path
        )

        all_dataset_summary.append(dataset_summary)
        all_missing_summary.extend(missing_summary)

    # Menyimpan ringkasan dataset
    summary_file = OUTPUT_DIR / "dataset_summary.csv"

    with summary_file.open(
        "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "dataset",
                "row_count",
                "column_count"
            ]
        )
        writer.writeheader()
        writer.writerows(all_dataset_summary)

    # Menyimpan ringkasan missing values
    missing_file = OUTPUT_DIR / "missing_values_summary.csv"

    with missing_file.open(
        "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "dataset",
                "column",
                "missing_count",
                "missing_percentage"
            ]
        )
        writer.writeheader()
        writer.writerows(all_missing_summary)

    print("\n" + "=" * 65)
    print("DATA PROFILING SELESAI")
    print("=" * 65)
    print(f"Dataset berhasil diperiksa: {len(csv_files)}")
    print(f"Output: {summary_file}")
    print(f"Output: {missing_file}")


if __name__ == "__main__":
    try:
        main()
    finally:
        spark.stop()
