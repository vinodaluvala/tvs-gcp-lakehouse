from pyspark.sql.functions import *
from utilities.utils import get_spark
from utilities.common_transformations import *

spark = get_spark("dealers_silver")

df = spark.read.format("bigquery") \
    .option("table", "tvs_bronze.dealers_bronze") \
    .load()

df = df.filter("""
    Dealer_ID IS NOT NULL
    AND Name IS NOT NULL
    AND Modified_Date IS NOT NULL
""")

df = standardize_text_column(df, ["Name","Country","State","City","Type"])
df = standardize_mobile_number(df, ["Phone"])
df = clean_email(df, ["Email"])

df = (
    df.withColumn("Created_Date", col("Created_Date").cast("timestamp"))
      .withColumn("Modified_Date", col("Modified_Date").cast("timestamp"))
      .withColumn("loaded_date", current_date())
      .withColumn("loaded_by", lit("gcp_dataproc"))
      .dropDuplicates(["Dealer_ID"])
)

df.write.mode("overwrite") \
  .format("bigquery") \
  .option("table", "tvs_silver.dealers_silver") \
  .save()

spark.stop()
