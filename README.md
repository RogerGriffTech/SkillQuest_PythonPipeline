## Learning objective:
Turn a one-off script into a small, tested and configurable Python package that a scheduler can run.



## Expected findings:
1) Package layout (src/, tests/, pyproject.toml) with an if __name__ == "__main__": entry point.
2) Configuration from environment variables or a config file; no hard-coded paths or secrets.
3) Structured logging and clear exit codes on failure.
4) At least 5 pytest tests, including one for bad input and one PySpark transformation tested with a local SparkSession.
5) GitHub link and the test output.



## Grading rubric:
- Package structure and entry point: 5
- Config and secrets handled correctly: 5
- Logging and error handling: 5
- Meaningful tests including PySpark: 10
