# tests/test_output_validator.py
import pandas as pd
import io
import json
from pathlib import Path

class OutputValidator:
    @staticmethod
    def load_expected(expected_path: str):
        path = Path(expected_path)
        if not path.exists():
            raise FileNotFoundError(f"Expected output file not found: {path}")

        if path.suffix == ".csv":
            return pd.read_csv(path)
        elif path.suffix == ".json":
            return pd.read_json(path)
        else:
            raise ValueError("Unsupported file type. Use .csv or .json")

    @staticmethod
    def normalize_df(df):
        """Ensure consistent column ordering and types for comparison."""
        df = df.copy()
        df.columns = [c.strip().lower() for c in df.columns]
        df = df.sort_values(list(df.columns)).reset_index(drop=True)
        return df

    @staticmethod
    def compare(actual_df: pd.DataFrame, expected_path: str):
        expected_df = OutputValidator.load_expected(expected_path)
        actual_df = OutputValidator.normalize_df(actual_df)
        expected_df = OutputValidator.normalize_df(expected_df)

        try:
            pd.testing.assert_frame_equal(
                actual_df,
                expected_df,
                check_dtype=False,
                check_like=True,
            )
            print("✅ Output matches expected result.")
            return True
        except AssertionError as e:
            print("❌ Output mismatch:")
            print(e)
            print("\nExpected:\n", expected_df)
            print("\nActual:\n", actual_df)
            return False