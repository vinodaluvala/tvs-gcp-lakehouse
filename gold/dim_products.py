from pyspark.sql.functions import *
from utilities.utils import get_spark

spark = get_spark("dim_products_stage")

df = spark.read.format("bigquery") \
    .option("table", "tvs_silver.products_silver") \
    .load()

df = (
    df.withColumn(
        "product_hash",
        sha2(concat_ws("||",
            col("Product_ID"),
            col("Model_Name"),
            col("Category"),
            col("Status")
        ), 256)
    )
    .withColumn(
        "Product_SK",
        abs(hash(col("Product_ID")))
    )
)

df.write.mode("overwrite") \
  .format("parquet") \
  .save("gs://tvs-motors-raw-vin/gold_staging/dim_products_stage/")

spark.stop()
