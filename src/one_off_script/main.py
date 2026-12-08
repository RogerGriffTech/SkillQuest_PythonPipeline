import logging
from pyspark.sql import SparkSession
from one_off_script.config import load_config
from one_off_script.logging_config import setup_logging

logger = logging.getLogger(__name__)


def main():
    # Start logging
    setup_logging()
    logger.info("Pipeline started")

    # Load environment configuration
    config = load_config()
    logger.info("Configuration loaded")

    # Initialize Spark
    spark = (
        SparkSession.builder
        .appName("CustomerTransactionETL")
        .master("local[*]")
        .getOrCreate()
    )

    logger.info("Spark session initialized")

    
    logger.info("Reading source transactions")
    # Read from source
    transactions = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(config["input_path"])
    )

    # Remove dupes based on transaction_id
    logger.info("Deduplicating transactions")

    processed_transactions = (
        transactions
        .dropDuplicates(["transaction_id"])
        .select(
            "transaction_id",
            "customer_id",
            "transaction_date",
            "amount",
            "status"
        )
    )

    processed_transactions.show(truncate=False)

    # Write output to Parquet
    logger.info("Writing processed transactions")

    (
        processed_transactions.write
        .mode("overwrite")
        .parquet(config["output_path"])
    )

    logger.info("Processed transactions written successfully")

    # Terminate the Spark session
    spark.stop()
    logger.info("Spark session terminated")

    logger.info("Pipeline completed successfully")


if __name__ == "__main__":
    main()
