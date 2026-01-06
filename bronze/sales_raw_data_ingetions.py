import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_date, lit, input_file_name, current_timestamp

spark = (
    SparkSession.builder
    .appName("sales_bronze")
    .config(
        "spark.datasource.bigquery.temporaryGcsBucket",
        "dataproc-temp-asia-south1-744294558664-yhhf9gs4"
    )
    .getOrCreate()
)
df = (
    spark.read
         .option("header", True)
         .csv("gs://tvs-motors-raw-vin/sales/*.csv")
         .withColumn("source_file", input_file_name())
         .withColumn("loaded_date", current_date())
         .withColumn("loaded_by", lit("gcp_dataproc"))
)
batch_id = sys.argv[1] if len(sys.argv) > 1 else "manual_run"
df = df.withColumn("batch_id", lit(batch_id)).withColumn("ingestion_time", current_timestamp())
(
    df.write
      .mode("overwrite")
      .format("bigquery")
      .option("table", "tvs_bronze.sales_bronze")
      .option(
          "temporaryGcsBucket",
          "dataproc-temp-asia-south1-744294558664-yhhf9gs4"
      )
      .save()
)

spark.stop()
