from pyspark.sql.functions import *
from utilities.utils import get_spark
from utilities.common_transformations import *

spark = get_spark("customers_silver")

df = spark.read.format("bigquery") \
    .option("table", "tvs_bronze.customers_bronze") \
    .load()

df = df.filter("""
    Customer_ID IS NOT NULL AND Customer_ID != 'NULL'
    AND Name IS NOT NULL AND Name != 'NULL'
    AND Modified_Date IS NOT NULL
""")

df = standardize_text_column(df, ["Name","Country","State","City","Type"])
df = standardize_mobile_number(df, ["Phone"])
df = clean_email(df, ["Email"])
df = standardize_date_to_yyyy_mm_dd(df, ["DOB"])

df = (
    df.withColumn("Created_Date", col("Created_Date").cast("timestamp"))
      .withColumn("Modified_Date", col("Modified_Date").cast("timestamp"))
      .withColumn("loaded_date", current_date())
      .withColumn("loaded_by", lit("gcp_dataproc"))
      .dropDuplicates(["Customer_ID"])
)

df.write.mode("overwrite") \
  .format("bigquery") \
  .option("table", "tvs_silver.customers_silver") \
  .save()

spark.stop()
