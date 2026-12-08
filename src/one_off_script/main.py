import logging
import sys
from pyspark.sql import SparkSession
from one_off_script.config import load_config
from one_off_script.logging_config import setup_logging

logger = logging.getLogger(__name__)


def main():
    # Start logging
    setup_logging()
    logger.info("Pipeline started")

    spark = None

    # Load environment configuration
    try:
        config = load_config()
        logger.info("Configuration loaded")

    except ValueError as e:
        logger.error(f"Configuration error: {e}")
        return 2

    try:
        # Initialize Spark
        spark = (
            SparkSession.builder
            .appName("CustomerTransactionETL")
            .master("local[*]")
            .getOrCreate()
        )

        logger.info("Spark session initialized")

        # Read from source
        logger.info("Reading source transactions")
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

    except Exception as e:
        logger.error(f"Pipeline execution failed: {e}")
        return 1

    finally:
        if spark is not None:
            try:
                spark.stop()
                logger.info("Spark session terminated")
            except Exception as e:
                logger.error(f"Spark session cleanup failed: {e}")
                return 1

    logger.info("Pipeline completed successfully")
    return 0


if __name__ == "__main__":
    sys.exit(main())