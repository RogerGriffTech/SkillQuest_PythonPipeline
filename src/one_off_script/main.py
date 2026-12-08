from pyspark.sql import SparkSession
from one_off_script.config import load_config


def main():
    # Load config variables from config file
    config = load_config()

    spark = (
        SparkSession.builder
        .appName("CustomerTransactionETL")
        .master("local[*]")
        .getOrCreate()
    )

    # Read from source
    transactions = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(config["input_path"])
    )

    # Remove dupes based on trans_id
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

    (
        processed_transactions.write
        .mode("overwrite")
        .parquet(config["output_path"]) # Write output to parquet
    )

    spark.stop() # Terminate the spark session at end of program


if __name__ == "__main__":
    main()