import os


def load_config():
    input_path = os.getenv("INPUT_PATH")
    output_path = os.getenv("OUTPUT_PATH")

    if not input_path:
        raise ValueError("INPUT_PATH is not configured")

    if not output_path:
        raise ValueError("OUTPUT_PATH is not configured")

    return {
        "input_path": input_path,
        "output_path": output_path
    }