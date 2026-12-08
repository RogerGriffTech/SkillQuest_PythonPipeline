from pyspark.sql import SparkSession
from pyspark.sql.functions import col


def main():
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
        .csv("Python for data engineerin_ a testable pipeline module/SkillQuest_PythonPipeline/data/transactions.csv")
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
        .parquet("Python for data engineerin_ a testable pipeline module/SkillQuest_PythonPipeline/output/processed_transactions") # Write out to parquet
    )

    spark.stop() # Terminate the spark session at end of program


if __name__ == "__main__":
    main()