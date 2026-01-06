from pyspark.sql.functions import *
from utilities.utils import get_spark

spark = get_spark("dim_employees_stage")

df = spark.read.format("bigquery") \
    .option("table", "tvs_silver.employees_silver") \
    .load()

df = (
    df.withColumn(
        "employee_hash",
        sha2(concat_ws("||",
            col("EmployeeID"),
            col("Name"),
            col("Role")
        ), 256)
    )
    .withColumn(
        "Employee_SK",
        abs(hash(col("EmployeeID")))
    )
)

df.write.mode("overwrite") \
  .format("parquet") \
  .save("gs://tvs-motors-raw-vin/gold_staging/dim_employees_stage/")

spark.stop()
