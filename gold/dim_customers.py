from pyspark.sql.functions import *
from utilities.utils import get_spark

spark = get_spark("dim_customers_stage")

df = spark.read.format("bigquery") \
    .option("table", "tvs_silver.customers_silver") \
    .load()

df = df.withColumn("customer_hash", sha2(concat_ws("||",col("Customer_ID"),col("Name"),col("City"),col("State"),col("Country")),256)).withColumn("Customer_SK",abs(hash(col("Customer_ID"))))
df.write.mode("overwrite") \
  .format("parquet") \
  .save("gs://tvs-motors-raw-vin/gold_staging/dim_customers_stage/")

spark.stop()