
import pytest
from one_off_script.config import load_config


def test_valid_config(monkeypatch):
    monkeypatch.setenv("INPUT_PATH", "data/transactions.csv")
    monkeypatch.setenv("OUTPUT_PATH", "output/transactions")

    config = load_config()

    assert config["input_path"] == "data/transactions.csv"
    assert config["output_path"] == "output/transactions"


def test_missing_input_path(monkeypatch):
    monkeypatch.delenv("INPUT_PATH", raising=False)
    monkeypatch.setenv("OUTPUT_PATH", "output/transactions")

    with pytest.raises(ValueError, match="INPUT_PATH"):
        load_config()


def test_missing_output_path(monkeypatch):
    monkeypatch.setenv("INPUT_PATH", "data/transactions.csv")
    monkeypatch.delenv("OUTPUT_PATH", raising=False)

    with pytest.raises(ValueError, match="OUTPUT_PATH"):
        load_config()
