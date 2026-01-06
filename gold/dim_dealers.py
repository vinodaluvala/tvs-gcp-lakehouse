from pyspark.sql.functions import *
from utilities.utils import get_spark

spark = get_spark("dim_dealers_stage")

df = spark.read.format("bigquery") \
    .option("table", "tvs_silver.dealers_silver") \
    .load()

df = (
    df.withColumn(
        "dealer_hash",
        sha2(concat_ws("||",
            col("Dealer_ID"),
            col("Name"),
            col("City"),
            col("State")
        ), 256)
    )
    .withColumn(
        "Dealer_SK",
        abs(hash(col("Dealer_ID")))
    )
)

df.write.mode("overwrite") \
  .format("parquet") \
  .save("gs://tvs-motors-raw-vin/gold_staging/dim_dealers_stage/")

spark.stop()
