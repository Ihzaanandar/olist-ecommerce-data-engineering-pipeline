
from pathlib import Path
import csv
import logging
import os
import subprocess
import sys
from datetime import timedelta

import pendulum

from airflow.sdk import dag, task


# =========================================================
# 1. PROJECT CONFIGURATION
# =========================================================

PROJECT_DIR = Path("/opt/airflow/project")

SRC_DIR = PROJECT_DIR / "src"
SQL_DIR = PROJECT_DIR / "sql"

RAW_DIR = PROJECT_DIR / "data" / "raw" / "olist"
PROCESSED_DIR = PROJECT_DIR / "data" / "processed"

logger = logging.getLogger(__name__)


# =========================================================
# 2. REQUIRED FILES AND SCRIPTS
# =========================================================

RAW_FILES = [
    "olist_customers_dataset.csv",
    "olist_geolocation_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
    "olist_order_reviews_dataset.csv",
    "olist_orders_dataset.csv",
    "olist_products_dataset.csv",
    "olist_sellers_dataset.csv",
    "product_category_name_translation.csv",
]

PYTHON_SCRIPTS = [
    "profile_data.py",
    "quality_checks.py",
    "transform.py",
    "load.py",
]

SQL_INITIALIZATION = [
    "01_create_schemas.sql",
    "02_create_staging_tables.sql",
]

SQL_DIMENSIONS = [
    "03_create_dimensions.sql",
]

SQL_LOAD_DIMENSIONS = [
    "04_load_dimensions.sql",
]

SQL_FACTS = [
    "05_create_facts.sql",
]

SQL_LOAD_FACTS = [
    "06_load_facts.sql",
]

SQL_ANALYTICS = [
    "11_create_analytics_views.sql",
    "12_fix_delivery_view.sql",
]


# =========================================================
# 3. ENVIRONMENT CONFIGURATION
# =========================================================

def get_database_config():

    required_variables = [
        "ECOMMERCE_DB_HOST",
        "ECOMMERCE_DB_PORT",
        "ECOMMERCE_DB_NAME",
        "ECOMMERCE_DB_USER",
        "ECOMMERCE_DB_PASSWORD",
    ]

    config = {}

    for variable in required_variables:
        value = os.getenv(variable)

        if not value:
            raise EnvironmentError(
                f"Environment variable {variable} belum tersedia."
            )

        config[variable] = value

    return config


# =========================================================
# 4. RUN PYTHON ETL SCRIPT
# =========================================================

def run_python_script(script_name):

    script_path = SRC_DIR / script_name

    if not script_path.exists():
        raise FileNotFoundError(
            f"Script tidak ditemukan: {script_path}"
        )

    logger.info("Starting Python script: %s", script_name)

    environment = os.environ.copy()

    environment["PYSPARK_PYTHON"] = sys.executable
    environment["PYSPARK_DRIVER_PYTHON"] = sys.executable
    environment["PYTHONUNBUFFERED"] = "1"

    command = [
        sys.executable,
        "-u",
        str(script_path),
    ]

    subprocess.run(
        command,
        cwd="/tmp",
        env=environment,
        check=True,
    )

    logger.info("Script completed successfully: %s", script_name)


# =========================================================
# 5. EXECUTE POSTGRESQL SQL FILE
# =========================================================

def execute_sql_file(filename):

    import psycopg2

    sql_path = SQL_DIR / filename

    if not sql_path.exists():
        raise FileNotFoundError(
            f"SQL file tidak ditemukan: {sql_path}"
        )

    config = get_database_config()

    sql_content = sql_path.read_text(
        encoding="utf-8"
    )

    logger.info("Executing SQL file: %s", filename)

    connection = psycopg2.connect(
        host=config["ECOMMERCE_DB_HOST"],
        port=int(config["ECOMMERCE_DB_PORT"]),
        dbname=config["ECOMMERCE_DB_NAME"],
        user=config["ECOMMERCE_DB_USER"],
        password=config["ECOMMERCE_DB_PASSWORD"],
        connect_timeout=15,
    )

    try:

        with connection.cursor() as cursor:
            cursor.execute(sql_content)

        connection.commit()

        logger.info(
            "SQL executed successfully: %s",
            filename
        )

    except Exception:

        connection.rollback()
        logger.exception(
            "SQL execution failed: %s",
            filename
        )

        raise

    finally:
        connection.close()


# =========================================================
# 6. EXECUTE MULTIPLE SQL FILES
# =========================================================

def execute_sql_files(filenames):

    for filename in filenames:
        execute_sql_file(filename)


# =========================================================
# 7. DAG DEFINITION
# =========================================================

@dag(
    dag_id="ecommerce_etl_pipeline",
    description=(
        "End-to-end ETL pipeline for Olist E-Commerce "
        "using PySpark, PostgreSQL and Apache Airflow"
    ),
    schedule=None,
    start_date=pendulum.datetime(
        2026, 11, 27, tz="Asia/Jakarta"
    ),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=[
        "ecommerce",
        "olist",
        "etl",
        "pyspark",
        "postgresql",
    ],
)
def ecommerce_etl_pipeline():

    # -----------------------------------------------------
    # TASK 1: PREFLIGHT CHECK
    # -----------------------------------------------------

    @task(
        task_id="preflight_check",
        execution_timeout=timedelta(minutes=5),
    )
    def preflight_check():

        logger.info("Starting preflight check.")

        if not PROJECT_DIR.exists():
            raise FileNotFoundError(PROJECT_DIR)

        if not SRC_DIR.exists():
            raise FileNotFoundError(SRC_DIR)

        if not SQL_DIR.exists():
            raise FileNotFoundError(SQL_DIR)

        # Check raw dataset files
        for filename in RAW_FILES:

            path = RAW_DIR / filename

            if not path.is_file():
                raise FileNotFoundError(
                    f"Dataset tidak ditemukan: {path}"
                )

        # Check Python scripts
        for filename in PYTHON_SCRIPTS:

            path = SRC_DIR / filename

            if not path.is_file():
                raise FileNotFoundError(
                    f"Python script tidak ditemukan: {path}"
                )

        # Check SQL files
        required_sql_files = (
            SQL_INITIALIZATION
            + SQL_DIMENSIONS
            + SQL_LOAD_DIMENSIONS
            + SQL_FACTS
            + SQL_LOAD_FACTS
            + SQL_ANALYTICS
        )

        for filename in required_sql_files:

            path = SQL_DIR / filename

            if not path.is_file():
                raise FileNotFoundError(
                    f"SQL file tidak ditemukan: {path}"
                )

        # Check database connection
        import psycopg2

        config = get_database_config()

        connection = psycopg2.connect(
            host=config["ECOMMERCE_DB_HOST"],
            port=int(config["ECOMMERCE_DB_PORT"]),
            dbname=config["ECOMMERCE_DB_NAME"],
            user=config["ECOMMERCE_DB_USER"],
            password=config["ECOMMERCE_DB_PASSWORD"],
            connect_timeout=15,
        )

        try:
            with connection.cursor() as cursor:

                cursor.execute(
                    "SELECT current_database(), current_user"
                )

                database, username = cursor.fetchone()

                logger.info(
                    "Connected to database=%s as user=%s",
                    database,
                    username,
                )

        finally:
            connection.close()

        logger.info(
            "Preflight successful. All files and dependencies found."
        )

    # -----------------------------------------------------
    # TASK 2: DATA PROFILING
    # -----------------------------------------------------

    @task(
        task_id="data_profiling",
        execution_timeout=timedelta(minutes=45),
    )
    def data_profiling():

        run_python_script("profile_data.py")

    # -----------------------------------------------------
    # TASK 3: DATA QUALITY CHECKS
    # -----------------------------------------------------

    @task(
        task_id="data_quality_checks",
        execution_timeout=timedelta(minutes=45),
    )
    def data_quality_checks():

        run_python_script("quality_checks.py")

    # -----------------------------------------------------
    # TASK 4: PYSPARK TRANSFORMATION
    # -----------------------------------------------------

    @task(
        task_id="pyspark_transformation",
        execution_timeout=timedelta(hours=2),
    )
    def pyspark_transformation():

        run_python_script("transform.py")

    # -----------------------------------------------------
    # TASK 5: INITIALIZE STAGING
    # -----------------------------------------------------

    @task(
        task_id="initialize_staging",
        execution_timeout=timedelta(minutes=10),
    )
    def initialize_staging():

        execute_sql_files(SQL_INITIALIZATION)

    # -----------------------------------------------------
    # TASK 6: LOAD STAGING
    # -----------------------------------------------------

    @task(
        task_id="load_staging",
        execution_timeout=timedelta(hours=2),
    )
    def load_staging():

        run_python_script("load.py")

    # -----------------------------------------------------
    # TASK 7: CREATE DIMENSIONS
    # -----------------------------------------------------

    @task(
        task_id="create_dimensions",
        execution_timeout=timedelta(minutes=10),
    )
    def create_dimensions():

        execute_sql_files(SQL_DIMENSIONS)

    # -----------------------------------------------------
    # TASK 8: LOAD DIMENSIONS
    # -----------------------------------------------------

    @task(
        task_id="load_dimensions",
        execution_timeout=timedelta(minutes=30),
    )
    def load_dimensions():

        execute_sql_files(SQL_LOAD_DIMENSIONS)

    # -----------------------------------------------------
    # TASK 9: CREATE FACT TABLES
    # -----------------------------------------------------

    @task(
        task_id="create_fact_tables",
        execution_timeout=timedelta(minutes=10),
    )
    def create_fact_tables():

        execute_sql_files(SQL_FACTS)

    # -----------------------------------------------------
    # TASK 10: LOAD FACT TABLES
    # -----------------------------------------------------

    @task(
        task_id="load_fact_tables",
        execution_timeout=timedelta(minutes=45),
    )
    def load_fact_tables():

        execute_sql_files(SQL_LOAD_FACTS)

    # -----------------------------------------------------
    # TASK 11: BUILD ANALYTICS VIEWS
    # -----------------------------------------------------

    @task(
        task_id="build_analytics_views",
        execution_timeout=timedelta(minutes=15),
    )
    def build_analytics_views():

        execute_sql_files(SQL_ANALYTICS)

    # -----------------------------------------------------
    # TASK 12: FINAL VALIDATION
    # -----------------------------------------------------

    @task(
        task_id="final_validation",
        execution_timeout=timedelta(minutes=15),
    )

    def final_validation():

        import csv
        import psycopg2

        config = get_database_config()

        connection = psycopg2.connect(
            host=config["ECOMMERCE_DB_HOST"],
            port=int(config["ECOMMERCE_DB_PORT"]),
            dbname=config["ECOMMERCE_DB_NAME"],
            user=config["ECOMMERCE_DB_USER"],
            password=config["ECOMMERCE_DB_PASSWORD"],
            connect_timeout=15,
        )

        try:
            with connection.cursor() as cursor:

                # =========================================
                # 1. VALIDASI 19 TABEL
                # =========================================

                checks = [
                    # STAGING: 9 tabel
                    ("staging.customers",
                     "SELECT COUNT(*) FROM staging.customers",
                     "SELECT COUNT(*) FROM staging.customers", 1),

                    ("staging.geolocation",
                     "SELECT COUNT(*) FROM staging.geolocation",
                     "SELECT COUNT(*) FROM staging.geolocation", 1),

                    ("staging.orders",
                     "SELECT COUNT(*) FROM staging.orders",
                     "SELECT COUNT(*) FROM staging.orders", 1),

                    ("staging.order_items",
                     "SELECT COUNT(*) FROM staging.order_items",
                     "SELECT COUNT(*) FROM staging.order_items", 1),

                    ("staging.order_payments",
                     "SELECT COUNT(*) FROM staging.order_payments",
                     "SELECT COUNT(*) FROM staging.order_payments", 1),

                    ("staging.order_reviews",
                     "SELECT COUNT(*) FROM staging.order_reviews",
                     "SELECT COUNT(*) FROM staging.order_reviews", 1),

                    ("staging.products",
                     "SELECT COUNT(*) FROM staging.products",
                     "SELECT COUNT(*) FROM staging.products", 1),

                    ("staging.sellers",
                     "SELECT COUNT(*) FROM staging.sellers",
                     "SELECT COUNT(*) FROM staging.sellers", 1),

                    ("staging.category_translation",
                     "SELECT COUNT(*) FROM staging.category_translation",
                     "SELECT COUNT(*) FROM staging.category_translation", 1),

                    # DIMENSION: 6 tabel
                    ("dw.dim_customer",
                     "SELECT COUNT(*) FROM staging.customers",
                     "SELECT COUNT(*) FROM dw.dim_customer", 1),

                    ("dw.dim_product",
                     "SELECT COUNT(*) FROM staging.products",
                     "SELECT COUNT(*) FROM dw.dim_product", 1),

                    ("dw.dim_seller",
                     "SELECT COUNT(*) FROM staging.sellers",
                     "SELECT COUNT(*) FROM dw.dim_seller", 1),

                    ("dw.dim_date",
                     "SELECT COUNT(*) FROM dw.dim_date",
                     "SELECT COUNT(*) FROM dw.dim_date", 1),

                    ("dw.dim_order_status",
                     "SELECT COUNT(*) FROM dw.dim_order_status",
                     "SELECT COUNT(*) FROM dw.dim_order_status", 1),

                    ("dw.dim_payment_method",
                     "SELECT COUNT(*) FROM dw.dim_payment_method",
                     "SELECT COUNT(*) FROM dw.dim_payment_method", 1),

                    # FACT: 4 tabel
                    ("dw.fact_orders",
                     "SELECT COUNT(*) FROM staging.orders",
                     "SELECT COUNT(*) FROM dw.fact_orders", 1),

                    ("dw.fact_order_items",
                     "SELECT COUNT(*) FROM staging.order_items",
                     "SELECT COUNT(*) FROM dw.fact_order_items", 1),

                    ("dw.fact_payments",
                     "SELECT COUNT(*) FROM staging.order_payments",
                     "SELECT COUNT(*) FROM dw.fact_payments", 1),

                    ("dw.fact_reviews",
                     "SELECT COUNT(*) FROM staging.order_reviews",
                     "SELECT COUNT(*) FROM dw.fact_reviews", 1),
                ]

                validation_results = []

                for name, source_query, target_query, minimum_rows in checks:

                    cursor.execute(source_query)
                    source_count = cursor.fetchone()[0]

                    cursor.execute(target_query)
                    target_count = cursor.fetchone()[0]

                    matched = (
                        source_count == target_count
                        and target_count >= minimum_rows
                    )

                    validation_results.append({
                        "table": name,
                        "source_count": source_count,
                        "target_count": target_count,
                        "matched": matched,
                    })

                    logger.info(
                        "%s: %s -> %s | MATCH=%s",
                        name,
                        source_count,
                        target_count,
                        matched,
                    )

                    if not matched:
                        raise RuntimeError(
                            f"Table validation failed: {name}"
                        )

                # =========================================
                # 2. VALIDASI ANALYTICS VIEWS
                # =========================================

                views = [
                    "vw_monthly_sales",
                    "vw_category_sales",
                    "vw_payment_method_analysis",
                    "vw_delivery_performance",
                    "vw_monthly_reviews",
                    "vw_order_payment_reconciliation",
                ]

                view_results = {}

                for view_name in views:

                    cursor.execute(
                        f"SELECT COUNT(*) FROM analytics.{view_name}"
                    )

                    row_count = cursor.fetchone()[0]

                    if row_count <= 0:
                        raise RuntimeError(
                            f"Analytics view is empty: {view_name}"
                        )

                    view_results[view_name] = row_count

                    logger.info(
                        "Analytics view %s: %s rows",
                        view_name,
                        row_count,
                    )

                # =========================================
                # 3. VALIDASI RECONCILIATION
                # =========================================

                cursor.execute(
                    "SELECT COUNT(*) FROM dw.fact_orders"
                )
                fact_orders_count = cursor.fetchone()[0]

                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM analytics.vw_order_payment_reconciliation
                    """
                )
                reconciliation_count = cursor.fetchone()[0]

                reconciliation_match = (
                    fact_orders_count == reconciliation_count
                )

                if not reconciliation_match:
                    raise RuntimeError(
                        "Order payment reconciliation count mismatch."
                    )

                # =========================================
                # 4. VALIDASI DELIVERY PERFORMANCE
                # =========================================

                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM dw.fact_orders f
                    JOIN dw.dim_order_status s
                        ON f.status_key = s.status_key
                    WHERE s.status_code = 'delivered'
                    """
                )

                delivered_orders = cursor.fetchone()[0]

                delivery_view_rows = view_results[
                    "vw_delivery_performance"
                ]

                delivery_match = (
                    delivered_orders == delivery_view_rows
                )

                if not delivery_match:
                    raise RuntimeError(
                        "Delivery performance view count mismatch."
                    )

                # =========================================
                # 5. VALIDASI LOAD SUMMARY
                # =========================================

                load_report = (
                    PROCESSED_DIR / "load_summary.csv"
                )

                if not load_report.is_file():
                    raise FileNotFoundError(load_report)

                with load_report.open(
                    "r",
                    encoding="utf-8",
                    newline="",
                ) as file:

                    report_rows = list(
                        csv.DictReader(file)
                    )

                if len(report_rows) != 9:
                    raise RuntimeError(
                        "Load report must contain nine datasets."
                    )

                if any(
                    row["row_count_match"].lower() != "true"
                    for row in report_rows
                ):
                    raise RuntimeError(
                        "There is a mismatch in load_summary.csv."
                    )

                # =========================================
                # 6. SIMPAN LAPORAN VALIDASI
                # =========================================

                report_path = (
                    PROCESSED_DIR / "pipeline_validation.txt"
                )

                with report_path.open(
                    "w",
                    encoding="utf-8",
                ) as file:

                    file.write(
                        "OLIST E-COMMERCE ETL VALIDATION\n"
                    )

                    file.write("=" * 55 + "\n")

                    file.write(
                        "\nTABLE VALIDATION (19 TABLES)\n"
                    )

                    file.write("-" * 55 + "\n")

                    for result in validation_results:

                        file.write(
                            f"{result['table']}: "
                            f"{result['source_count']} -> "
                            f"{result['target_count']} | "
                            f"MATCH={result['matched']}\n"
                        )

                    file.write("\nANALYTICS VIEWS\n")
                    file.write("-" * 55 + "\n")

                    for name, count in view_results.items():

                        file.write(
                            f"{name}: {count} rows | "
                            f"NON_EMPTY=True\n"
                        )

                    file.write("\nRECONCILIATION CHECK\n")
                    file.write("-" * 55 + "\n")

                    file.write(
                        f"Fact orders: {fact_orders_count}\n"
                    )

                    file.write(
                        f"Reconciliation rows: "
                        f"{reconciliation_count}\n"
                    )

                    file.write(
                        f"Reconciliation MATCH: "
                        f"{reconciliation_match}\n"
                    )

                    file.write("\nDELIVERY PERFORMANCE CHECK\n")
                    file.write("-" * 55 + "\n")

                    file.write(
                        f"Delivered orders: {delivered_orders}\n"
                    )

                    file.write(
                        f"Delivery view rows: {delivery_view_rows}\n"
                    )

                    file.write(
                        f"Delivery MATCH: {delivery_match}\n"
                    )

                    file.write("\nLOAD SUMMARY CHECK\n")
                    file.write("-" * 55 + "\n")

                    file.write(
                        f"Datasets loaded: {len(report_rows)}\n"
                    )

                    file.write(
                        "All row_count_match: True\n"
                    )

                    file.write(
                        "\nPIPELINE VALIDATION: SUCCESS\n"
                    )

                logger.info(
                    "Final validation completed. Report: %s",
                    report_path,
                )

        finally:
            connection.close()

    # =====================================================
    # 8. TASK DEPENDENCIES
    # =====================================================

    t1 = preflight_check()
    t2 = data_profiling()
    t3 = data_quality_checks()
    t4 = pyspark_transformation()
    t5 = initialize_staging()
    t6 = load_staging()
    t7 = create_dimensions()
    t8 = load_dimensions()
    t9 = create_fact_tables()
    t10 = load_fact_tables()
    t11 = build_analytics_views()
    t12 = final_validation()

    (
        t1
        >> t2
        >> t3
        >> t4
        >> t5
        >> t6
        >> t7
        >> t8
        >> t9
        >> t10
        >> t11
        >> t12
    )


ecommerce_etl_pipeline()
