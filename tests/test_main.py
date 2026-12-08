
from one_off_script.main import main
from pyspark.sql import SparkSession


def test_missing_configuration(monkeypatch):
    monkeypatch.delenv("INPUT_PATH", raising=False)
    monkeypatch.setenv("OUTPUT_PATH", "output/test")

    assert main() == 2


def test_deduplication(spark, tmp_path, monkeypatch):
    input_path = tmp_path / "transactions.csv"
    output_path = tmp_path / "processed"

    input_path.write_text(
        "transaction_id,customer_id,transaction_date,amount,status\n"
        "T001,101,2026-12-01,150.00,completed\n"
        "T002,102,2026-12-01,250.00,completed\n"
        "T001,101,2026-12-01,150.00,completed\n",
        encoding="utf-8"
    )

    monkeypatch.setenv("INPUT_PATH", str(input_path))
    monkeypatch.setenv("OUTPUT_PATH", str(output_path))

    assert main() == 0

    # main() stops Spark, so restart it to read the output.
    verification_spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("VerifyDeduplication")
        .getOrCreate()
    )

    try:
        result = verification_spark.read.parquet(str(output_path))

        assert result.count() == 2
        assert result.select("transaction_id").distinct().count() == 2

        assert {
            row.transaction_id for row in result.collect()
        } == {"T001", "T002"}

    finally:
        verification_spark.stop()


def test_unique_transactions(spark, tmp_path, monkeypatch):
    input_path = tmp_path / "transactions.csv"
    output_path = tmp_path / "processed"

    input_path.write_text(
        "transaction_id,customer_id,transaction_date,amount,status\n"
        "T001,101,2026-12-01,150.00,completed\n"
        "T002,102,2026-12-01,250.00,pending\n"
        "T003,103,2026-12-02,75.00,completed\n",
        encoding="utf-8"
    )

    monkeypatch.setenv("INPUT_PATH", str(input_path))
    monkeypatch.setenv("OUTPUT_PATH", str(output_path))

    assert main() == 0

    verification_spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("VerifyUniqueTransactions")
        .getOrCreate()
    )

    try:
        result = verification_spark.read.parquet(str(output_path))

        assert result.count() == 3

        assert {
            row.transaction_id for row in result.collect()
        } == {"T001", "T002", "T003"}

    finally:
        verification_spark.stop()


def test_bad_input(spark, tmp_path, monkeypatch):
    input_path = tmp_path / "nonexistent.csv"
    output_path = tmp_path / "processed"

    monkeypatch.setenv("INPUT_PATH", str(input_path))
    monkeypatch.setenv("OUTPUT_PATH", str(output_path))

    assert main() == 1
    assert not output_path.exists()
