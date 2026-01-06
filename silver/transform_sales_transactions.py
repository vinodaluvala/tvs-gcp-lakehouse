from pyspark.sql.functions import *
from utilities.utils import get_spark

spark = get_spark("sales_transactions_silver")

df = spark.read.format("bigquery") \
    .option("table", "tvs_bronze.sales_bronze") \
    .load()

df = df.filter("""
    Sale_ID IS NOT NULL
    AND Dealer_ID IS NOT NULL
    AND Product_ID IS NOT NULL
    AND Customer_ID IS NOT NULL
    AND Employee_ID IS NOT NULL
    AND Quantity IS NOT NULL
    AND Unit_Price IS NOT NULL
    AND Modified_Date IS NOT NULL
""")

df = (
    df.withColumn("Sale_Date", col("Sale_Date").cast("date"))
      .withColumn("Quantity", col("Quantity").cast("int"))
      .withColumn("Unit_Price", col("Unit_Price").cast("decimal(10,2)"))
      .withColumn("Discount", col("Discount").cast("decimal(10,2)"))
      .withColumn("NetPrice",
          col("Unit_Price") * col("Quantity") - coalesce(col("Discount"), lit(0))
      )
      .withColumn("Created_Date", col("Created_Date").cast("timestamp"))
      .withColumn("Modified_Date", col("Modified_Date").cast("timestamp"))
      .withColumn("loaded_date", current_date())
      .withColumn("loaded_by", lit("gcp_dataproc"))
      .dropDuplicates(["Sale_ID"])
)

df.write.mode("overwrite") \
  .format("bigquery") \
  .option("table", "tvs_silver.sales_silver") \
  .save()

spark.stop()
