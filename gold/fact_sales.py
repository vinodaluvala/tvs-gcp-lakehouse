from pyspark.sql.functions import *
from utilities.utils import get_spark

spark = get_spark("fact_sales_stage")

df = spark.read.format("bigquery") \
    .option("table", "tvs_silver.sales_silver") \
    .load()

df = (
    df.withColumn(
        "fact_hash",
        sha2(concat_ws("||",
            col("Sale_ID"),
            col("Dealer_ID"),
            col("Product_ID"),
            col("Customer_ID"),
            col("Employee_ID"),
            col("NetPrice")
        ), 256)
    )
)

df.write.mode("overwrite") \
  .format("parquet") \
  .save("gs://tvs-motors-raw-vin/gold_staging/fact_sales_stage/")

spark.stop()
