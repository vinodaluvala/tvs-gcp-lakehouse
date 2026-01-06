from pyspark.sql.functions import *
from utilities.utils import get_spark
from utilities.common_transformations import *

spark = get_spark("products_silver")

df = spark.read.format("bigquery") \
    .option("table", "tvs_bronze.products_bronze") \
    .load()

df = df.filter("""
    Product_ID IS NOT NULL
    AND Model_Name IS NOT NULL
    AND Modified_Date IS NOT NULL
""")

df = standardize_text_column(df, ["Category","Engine_Type","Status"])
df = standardize_date_to_yyyy_mm_dd(df, ["Launch_Date"])

df = (
    df.withColumn("Model_Name", initcap(trim(col("Model_Name"))))
      .withColumn("Price", col("Price").cast("decimal(10,2)"))
      .withColumn("Created_Date", col("Created_Date").cast("timestamp"))
      .withColumn("Modified_Date", col("Modified_Date").cast("timestamp"))
      .withColumn("loaded_date", current_date())
      .withColumn("loaded_by", lit("gcp_dataproc"))
      .dropDuplicates(["Product_ID"])
)

df.write.mode("overwrite") \
  .format("bigquery") \
  .option("table", "tvs_silver.products_silver") \
  .save()

spark.stop()
