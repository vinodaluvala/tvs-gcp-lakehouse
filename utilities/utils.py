from pyspark.sql import SparkSession
TEMP_BUCKET = "dataproc-temp-asia-south1-744294558664-yhhf9gs4"

def get_spark(app_name: str) -> SparkSession:
    """
    Creates SparkSession with BigQuery temp bucket configured.
    REQUIRED for Dataproc + BigQuery writes.
    """
    return (
        SparkSession.builder
        .appName(app_name)
        .config(
            "spark.datasource.bigquery.temporaryGcsBucket",
            TEMP_BUCKET
        )
        .getOrCreate()
    )