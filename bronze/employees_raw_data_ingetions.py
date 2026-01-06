import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_date, lit, input_file_name,current_timestamp

spark = (
    SparkSession.builder
    .appName("employees_bronze")
    .config(
        "spark.datasource.bigquery.temporaryGcsBucket",
        "dataproc-temp-asia-south1-744294558664-yhhf9gs4"
    )
    .getOrCreate()
)

batch_id = sys.argv[1] if len(sys.argv) > 1 else "manual_run"

df = (
    spark.read.option("header", True)
    .csv("gs://tvs-motors-raw-vin/employee/*.csv")
    .withColumn("source_file", input_file_name())
    .withColumn("loaded_date", current_date())
    .withColumn("loaded_by", lit("gcp_dataproc"))
    .withColumn("batch_id", lit(batch_id))
    .withColumn("ingestion_time", current_timestamp())
)

(
    df.write
      .mode("overwrite")
      .format("bigquery")
      .option("table", "tvs_bronze.employees_bronze")
      .option(
          "temporaryGcsBucket",
          "dataproc-temp-asia-south1-744294558664-yhhf9gs4"
      )
      .save()
)


spark.stop()
