from airflow import DAG
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago

# -------------------------------------------------------------------
# GLOBAL CONFIG
# -------------------------------------------------------------------
PROJECT_REGION = "asia-south1"
CLUSTER_NAME = "tvs-dataproc-cluster"
CODE_BUCKET = "gs://tvs-motors-code-vin"
UTILS_ZIP = f"{CODE_BUCKET}/utilities.zip"

# Batch id from Airflow execution timestamp
BATCH_ID = "{{ ts_nodash }}"

# -------------------------------------------------------------------
# DAG DEFINITION
# -------------------------------------------------------------------
with DAG(
    dag_id="tvs_bronze_silver_pipeline",
    start_date=days_ago(1),
    schedule_interval=None,
    catchup=False,
    tags=["tvs", "lakehouse", "batch"]
):

    start = EmptyOperator(task_id="start")

    # =========================
    # BRONZE (SERIAL)
    # =========================
    bronze_customers = DataprocSubmitJobOperator(
        task_id="bronze_customers",
        region=PROJECT_REGION,
        job={
            "placement": {"cluster_name": CLUSTER_NAME},
            "pyspark_job": {
                "main_python_file_uri": f"{CODE_BUCKET}/code/bronze/customers_raw_data_ingetions.py",
                "args": [BATCH_ID],
                "python_file_uris": [UTILS_ZIP],
            },
        },
    )

    bronze_employees = DataprocSubmitJobOperator(
        task_id="bronze_employees",
        region=PROJECT_REGION,
        job={
            "placement": {"cluster_name": CLUSTER_NAME},
            "pyspark_job": {
                "main_python_file_uri": f"{CODE_BUCKET}/code/bronze/employees_raw_data_ingetions.py",
                "args": [BATCH_ID],
                "python_file_uris": [UTILS_ZIP],
            },
        },
    )

    bronze_products = DataprocSubmitJobOperator(
        task_id="bronze_products",
        region=PROJECT_REGION,
        job={
            "placement": {"cluster_name": CLUSTER_NAME},
            "pyspark_job": {
                "main_python_file_uri": f"{CODE_BUCKET}/code/bronze/products_raw_data_ingetions.py",
                "args": [BATCH_ID],
                "python_file_uris": [UTILS_ZIP],
            },
        },
    )

    bronze_dealers = DataprocSubmitJobOperator(
        task_id="bronze_dealers",
        region=PROJECT_REGION,
        job={
            "placement": {"cluster_name": CLUSTER_NAME},
            "pyspark_job": {
                "main_python_file_uri": f"{CODE_BUCKET}/code/bronze/dealers_raw_data_ingetions.py",
                "args": [BATCH_ID],
                "python_file_uris": [UTILS_ZIP],
            },
        },
    )

    bronze_sales = DataprocSubmitJobOperator(
        task_id="bronze_sales",
        region=PROJECT_REGION,
        job={
            "placement": {"cluster_name": CLUSTER_NAME},
            "pyspark_job": {
                "main_python_file_uri": f"{CODE_BUCKET}/code/bronze/sales_raw_data_ingetions.py",
                "args": [BATCH_ID],
                "python_file_uris": [UTILS_ZIP],
            },
        },
    )

    bronze_done = EmptyOperator(task_id="bronze_done")

    # =========================
    # SILVER (SERIAL)
    # =========================
    silver_customers = DataprocSubmitJobOperator(
        task_id="silver_customers",
        region=PROJECT_REGION,
        job={
            "placement": {"cluster_name": CLUSTER_NAME},
            "pyspark_job": {
                "main_python_file_uri": f"{CODE_BUCKET}/code/silver/transform_customers.py",
                "python_file_uris": [UTILS_ZIP],
            },
        },
    )

    silver_employees = DataprocSubmitJobOperator(
        task_id="silver_employees",
        region=PROJECT_REGION,
        job={
            "placement": {"cluster_name": CLUSTER_NAME},
            "pyspark_job": {
                "main_python_file_uri": f"{CODE_BUCKET}/code/silver/transform_employees.py",
                "python_file_uris": [UTILS_ZIP],
            },
        },
    )

    silver_products = DataprocSubmitJobOperator(
        task_id="silver_products",
        region=PROJECT_REGION,
        job={
            "placement": {"cluster_name": CLUSTER_NAME},
            "pyspark_job": {
                "main_python_file_uri": f"{CODE_BUCKET}/code/silver/transform_products.py",
                "python_file_uris": [UTILS_ZIP],
            },
        },
    )

    silver_dealers = DataprocSubmitJobOperator(
        task_id="silver_dealers",
        region=PROJECT_REGION,
        job={
            "placement": {"cluster_name": CLUSTER_NAME},
            "pyspark_job": {
                "main_python_file_uri": f"{CODE_BUCKET}/code/silver/transform_dealer.py",
                "python_file_uris": [UTILS_ZIP],
            },
        },
    )

    silver_sales = DataprocSubmitJobOperator(
        task_id="silver_sales",
        region=PROJECT_REGION,
        job={
            "placement": {"cluster_name": CLUSTER_NAME},
            "pyspark_job": {
                "main_python_file_uri": f"{CODE_BUCKET}/code/silver/transform_sales_transactions.py",
                "python_file_uris": [UTILS_ZIP],
            },
        },
    )

    silver_done = EmptyOperator(task_id="silver_done")

    # =========================
    # GOLD STAGING (SERIAL)
    # =========================
    gold_stage_customers = BigQueryInsertJobOperator(
        task_id="gold_stage_customers",
        configuration={
            "query": {
                "query": """
CREATE OR REPLACE TABLE tvs_gold_staging.dim_customers_stage AS
SELECT
  Customer_ID,
  Name,
  CAST(Phone AS INT64) AS Phone,
  TO_HEX(SHA256(CONCAT(
    Customer_ID,
    Name,
    CAST(Phone AS STRING)
  ))) AS customer_hash
FROM tvs_silver.customers_silver
""",
                "useLegacySql": False,
            }
        },
    )

    gold_stage_products = BigQueryInsertJobOperator(
        task_id="gold_stage_products",
        configuration={
            "query": {
                "query": """
CREATE OR REPLACE TABLE tvs_gold_staging.dim_products_stage AS
SELECT
  Product_ID,
  Model_Name,
  Category,
  Status,
  TO_HEX(SHA256(CONCAT(
    Product_ID,
    Model_Name,
    Category,
    Status
  ))) AS product_hash
FROM tvs_silver.products_silver
""",
                "useLegacySql": False,
            }
        },
    )

    gold_stage_employees = BigQueryInsertJobOperator(
        task_id="gold_stage_employees",
        configuration={
            "query": {
                "query": """
CREATE OR REPLACE TABLE tvs_gold_staging.dim_employees_stage AS
SELECT
  EmployeeID,
  Name,
  Role,
  TO_HEX(SHA256(CONCAT(
    EmployeeID,
    Name,
    Role
  ))) AS employee_hash
FROM tvs_silver.employees_silver
""",
                "useLegacySql": False,
            }
        },
    )

    gold_stage_dealers = BigQueryInsertJobOperator(
        task_id="gold_stage_dealers",
        configuration={
            "query": {
                "query": """
CREATE OR REPLACE TABLE tvs_gold_staging.dim_dealers_stage AS
SELECT
  Dealer_ID,
  Name,
  City,
  State,
  TO_HEX(SHA256(CONCAT(
    Dealer_ID,
    Name,
    City,
    State
  ))) AS dealer_hash
FROM tvs_silver.dealers_silver
""",
                "useLegacySql": False,
            }
        },
    )

    gold_stage_sales = BigQueryInsertJobOperator(
        task_id="gold_stage_sales",
        configuration={
            "query": {
                "query": """
CREATE OR REPLACE TABLE tvs_gold_staging.fact_sales_stage AS
SELECT
  Sale_ID,
  Dealer_ID,
  Product_ID,
  Customer_ID,
  Employee_ID,
  NetPrice,
  TO_HEX(SHA256(CONCAT(
    Sale_ID,
    Dealer_ID,
    Product_ID,
    Customer_ID,
    Employee_ID,
    CAST(NetPrice AS STRING)
  ))) AS fact_hash
FROM tvs_silver.sales_silver
""",
                "useLegacySql": False,
            }
        },
    )

    # =========================
    # GOLD MERGES (SERIAL)
    # =========================
    gold_dim_customers = BigQueryInsertJobOperator(
        task_id="gold_dim_customers",
        configuration={
            "query": {
                "query": """
MERGE tvs_gold.dim_customers T
USING (
  SELECT
    S.Customer_ID,
    S.Name,
    S.customer_hash,
    ROW_NUMBER() OVER (ORDER BY S.Customer_ID)
      + IFNULL((SELECT MAX(Customer_SK) FROM tvs_gold.dim_customers), 0)
      AS new_customer_sk
  FROM tvs_gold_staging.dim_customers_stage S
) S
ON T.Customer_ID = S.Customer_ID
AND T.is_current = TRUE

WHEN MATCHED
AND T.customer_hash != S.customer_hash
THEN
  UPDATE SET
    is_current   = FALSE,
    effective_to = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN
  INSERT (
    Customer_SK,
    Customer_ID,
    Name,
    customer_hash,
    effective_from,
    effective_to,
    is_current
  )
  VALUES (
    S.new_customer_sk,
    S.Customer_ID,
    S.Name,
    S.customer_hash,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
  );
""",
                "useLegacySql": False,
            }
        },
    )

    gold_dim_products = BigQueryInsertJobOperator(
        task_id="gold_dim_products",
        configuration={
            "query": {
                "query": """
MERGE tvs_gold.dim_products T
USING (
  SELECT
    S.Product_ID,
    S.Model_Name,
    S.Category,
    S.Status,
    S.product_hash,
    ROW_NUMBER() OVER (ORDER BY S.Product_ID)
      + IFNULL((SELECT MAX(Product_SK) FROM tvs_gold.dim_products), 0)
      AS new_product_sk
  FROM tvs_gold_staging.dim_products_stage S
) S
ON T.Product_ID = S.Product_ID
AND T.is_current = TRUE

WHEN MATCHED
AND T.product_hash != S.product_hash
THEN
  UPDATE SET
    is_current   = FALSE,
    effective_to = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN
  INSERT (
    Product_SK,
    Product_ID,
    Model_Name,
    Category,
    Status,
    product_hash,
    effective_from,
    effective_to,
    is_current
  )
  VALUES (
    S.new_product_sk,
    S.Product_ID,
    S.Model_Name,
    S.Category,
    S.Status,
    S.product_hash,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
  )
""",
                "useLegacySql": False,
            }
        },
    )

    gold_dim_employees = BigQueryInsertJobOperator(
        task_id="gold_dim_employees",
        configuration={
            "query": {
                "query": """
MERGE tvs_gold.dim_employees T
USING (
  SELECT
    S.EmployeeID,
    S.Name,
    S.Role,
    S.employee_hash,
    ROW_NUMBER() OVER (ORDER BY S.EmployeeID)
      + IFNULL((SELECT MAX(Employee_SK) FROM tvs_gold.dim_employees), 0)
      AS new_employee_sk
  FROM tvs_gold_staging.dim_employees_stage S
) S
ON T.EmployeeID = S.EmployeeID
AND T.is_current = TRUE

WHEN MATCHED
AND T.employee_hash != S.employee_hash
THEN
  UPDATE SET
    is_current   = FALSE,
    effective_to = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN
  INSERT (
    Employee_SK,
    EmployeeID,
    Name,
    Role,
    employee_hash,
    effective_from,
    effective_to,
    is_current
  )
  VALUES (
    S.new_employee_sk,
    S.EmployeeID,
    S.Name,
    S.Role,
    S.employee_hash,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
  )
""",
                "useLegacySql": False,
            }
        },
    )

    gold_dim_dealers = BigQueryInsertJobOperator(
        task_id="gold_dim_dealers",
        configuration={
            "query": {
                "query": """
MERGE tvs_gold.dim_dealers T
USING (
  SELECT
    S.Dealer_ID,
    S.Name,
    S.City,
    S.State,
    S.dealer_hash,
    ROW_NUMBER() OVER (ORDER BY S.Dealer_ID)
      + IFNULL((SELECT MAX(Dealer_SK) FROM tvs_gold.dim_dealers), 0)
      AS new_dealer_sk
  FROM tvs_gold_staging.dim_dealers_stage S
) S
ON T.Dealer_ID = S.Dealer_ID
AND T.is_current = TRUE

WHEN MATCHED
AND T.dealer_hash != S.dealer_hash
THEN
  UPDATE SET
    is_current   = FALSE,
    effective_to = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN
  INSERT (
    Dealer_SK,
    Dealer_ID,
    Name,
    City,
    State,
    dealer_hash,
    effective_from,
    effective_to,
    is_current
  )
  VALUES (
    S.new_dealer_sk,
    S.Dealer_ID,
    S.Name,
    S.City,
    S.State,
    S.dealer_hash,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
  )
""",
                "useLegacySql": False,
            }
        },
    )

    gold_fact_sales = BigQueryInsertJobOperator(
        task_id="gold_fact_sales",
        configuration={
            "query": {
                "query": """
MERGE tvs_gold.fact_sales T
USING tvs_gold_staging.fact_sales_stage S
ON T.Sale_ID = S.Sale_ID

WHEN MATCHED
AND T.fact_hash != S.fact_hash
THEN
  UPDATE SET
    Dealer_ID   = S.Dealer_ID,
    Product_ID  = S.Product_ID,
    Customer_ID = S.Customer_ID,
    Employee_ID = S.Employee_ID,
    NetPrice    = S.NetPrice,
    fact_hash   = S.fact_hash

WHEN NOT MATCHED THEN
  INSERT (
    Sale_ID,
    Dealer_ID,
    Product_ID,
    Customer_ID,
    Employee_ID,
    NetPrice,
    fact_hash
  )
  VALUES (
    S.Sale_ID,
    S.Dealer_ID,
    S.Product_ID,
    S.Customer_ID,
    S.Employee_ID,
    S.NetPrice,
    S.fact_hash
  )
""",
                "useLegacySql": False,
            }
        },
    )

    # =========================
    # DAG DEPENDENCIES
    # =========================
    start \
        >> bronze_customers \
        >> bronze_employees \
        >> bronze_products \
        >> bronze_dealers \
        >> bronze_sales \
        >> bronze_done \
        >> silver_customers \
        >> silver_employees \
        >> silver_products \
        >> silver_dealers \
        >> silver_sales \
        >> silver_done \
        >> gold_stage_customers \
        >> gold_stage_products \
        >> gold_stage_employees \
        >> gold_stage_dealers \
        >> gold_stage_sales \
        >> gold_dim_customers \
        >> gold_dim_products \
        >> gold_dim_employees \
        >> gold_dim_dealers \
        >> gold_fact_sales