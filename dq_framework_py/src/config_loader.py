"""
config_loader.py
=================
Reads the DQ rules config file and turns it into the list-of-dicts shape
`DataQuality.process_dq_checks` / `dq_load` expect.

Config file columns (config/dq_rules_config.csv):
    DATASET_NM     - logical dataset name (e.g. "CUSTOMERS"). This is what
                     ties a config row to an input file -- see
                     pipeline.infer_dataset_name for how a filename maps to
                     this name.
    CLMN_NM        - column name in the file this rule checks.
    DQ_FUNCTION_NM - name of a DataQuality method to run, e.g.
                     "apply_char_length_check". Must match a real method.
    DQ_EXPRESSION  - JSON object of keyword arguments for that function,
                     e.g. {"char_length": [15, 15]}. Empty/blank means "no
                     extra arguments".
    IS_ACTIVE      - "Y" or "N". Optional column; missing = "Y" for every row.
                     Flip a row to "N" to disable a rule without deleting it.

Adding a new file type is just adding rows here with a new DATASET_NM --
no code changes required.
"""
import json
from pathlib import Path

import pandas as pd

REQUIRED_COLUMNS = ["DATASET_NM", "CLMN_NM", "DQ_FUNCTION_NM", "DQ_EXPRESSION"]


def load_dq_config(config_path: str) -> pd.DataFrame:
    """Reads the full config file and drops any row flagged IS_ACTIVE = N."""
    config_path = Path(config_path)
    if not config_path.exists():
        raise FileNotFoundError(f"DQ config file not found: {config_path}")

    config_df = pd.read_csv(config_path, dtype=str).fillna("")

    missing = [c for c in REQUIRED_COLUMNS if c not in config_df.columns]
    if missing:
        raise ValueError(f"DQ config file '{config_path}' is missing required column(s): {missing}")

    if "IS_ACTIVE" not in config_df.columns:
        config_df["IS_ACTIVE"] = "Y"

    active_df = config_df[config_df["IS_ACTIVE"].str.upper() != "N"].reset_index(drop=True)
    return active_df


def get_rules_for_dataset(config_df: pd.DataFrame, dataset_name: str) -> list:
    """
    Returns the active rules for one dataset as a list of dicts:
    [{"CLMN_NM": ..., "DQ_FUNCTION_NM": ..., "DQ_EXPRESSION": {...}}, ...]
    matched case-insensitively against DATASET_NM.
    """
    subset = config_df[config_df["DATASET_NM"].str.upper() == dataset_name.upper()]

    rules = []
    for _, row in subset.iterrows():
        raw_expression = row["DQ_EXPRESSION"].strip()
        try:
            expression = json.loads(raw_expression) if raw_expression else {}
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"Could not parse DQ_EXPRESSION for {dataset_name}.{row['CLMN_NM']} "
                f"({row['DQ_FUNCTION_NM']}): {raw_expression!r}"
            ) from exc

        rules.append({
            "CLMN_NM": row["CLMN_NM"],
            "DQ_FUNCTION_NM": row["DQ_FUNCTION_NM"],
            "DQ_EXPRESSION": expression,
        })
    return rules
