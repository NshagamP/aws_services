"""
test_pipeline.py
=================
Covers the parts that make this a *framework* rather than a one-off script:
- config loading / filtering (src/config_loader.py)
- dataset-name inference from a filename
- the full read -> check -> passed/dq_error-folder flow (src/pipeline.py)

Uses pytest's tmp_path fixture so every test gets its own throwaway folder --
nothing here touches the real data/ directory.
"""
import json

import pandas as pd
import pytest

from src.config_loader import load_dq_config, get_rules_for_dataset
from src.pipeline import infer_dataset_name, run_dq_pipeline


# ---------------------------------------------------------------------- #
# dataset name inference
# ---------------------------------------------------------------------- #
@pytest.mark.parametrize("filename,expected", [
    ("customers-100.csv", "CUSTOMERS"),
    ("products-10.csv", "PRODUCTS"),
    ("orders_20260101.csv", "ORDERS"),
    ("returns.csv", "RETURNS"),  # no trailing number -- whole stem is used
])
def test_infer_dataset_name(filename, expected):
    assert infer_dataset_name(filename) == expected


# ---------------------------------------------------------------------- #
# config loader
# ---------------------------------------------------------------------- #
@pytest.fixture
def sample_config_path(tmp_path):
    config_df = pd.DataFrame([
        {"DATASET_NM": "CUSTOMERS", "CLMN_NM": "First Name", "DQ_FUNCTION_NM": "apply_char_length_check",
         "DQ_EXPRESSION": json.dumps({"char_length": [2, 50]}), "IS_ACTIVE": "Y"},
        {"DATASET_NM": "CUSTOMERS", "CLMN_NM": "Old Rule", "DQ_FUNCTION_NM": "apply_char_length_check",
         "DQ_EXPRESSION": json.dumps({"char_length": [1, 5]}), "IS_ACTIVE": "N"},  # disabled
        {"DATASET_NM": "PRODUCTS", "CLMN_NM": "Price", "DQ_FUNCTION_NM": "apply_decimal_check",
         "DQ_EXPRESSION": json.dumps({"scale": 2}), "IS_ACTIVE": "Y"},
    ])
    path = tmp_path / "dq_rules_config.csv"
    config_df.to_csv(path, index=False)
    return path


def test_load_dq_config_drops_inactive_rows(sample_config_path):
    config_df = load_dq_config(sample_config_path)
    assert len(config_df) == 2  # the IS_ACTIVE=N row is dropped
    assert "Old Rule" not in config_df["CLMN_NM"].tolist()


def test_get_rules_for_dataset_filters_and_parses_expression(sample_config_path):
    config_df = load_dq_config(sample_config_path)
    rules = get_rules_for_dataset(config_df, "customers")  # case-insensitive match
    assert len(rules) == 1
    assert rules[0]["CLMN_NM"] == "First Name"
    assert rules[0]["DQ_EXPRESSION"] == {"char_length": [2, 50]}


def test_load_dq_config_missing_file_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_dq_config(tmp_path / "does_not_exist.csv")


def test_load_dq_config_missing_required_column_raises(tmp_path):
    bad_config = pd.DataFrame([{"DATASET_NM": "X", "CLMN_NM": "y"}])  # missing DQ_FUNCTION_NM / DQ_EXPRESSION
    path = tmp_path / "bad_config.csv"
    bad_config.to_csv(path, index=False)
    with pytest.raises(ValueError):
        load_dq_config(path)


# ---------------------------------------------------------------------- #
# full pipeline: read -> check -> passed/dq_error folders
# ---------------------------------------------------------------------- #
@pytest.fixture
def mini_project(tmp_path):
    """A tiny end-to-end project: one input file + one config, two good rows and one bad row."""
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    input_path = input_dir / "widgets-3.csv"
    pd.DataFrame({
        "Widget Id": ["ABC123", "XYZ999", "BAD"],   # "BAD" is only 3 chars
        "Price": ["10.00", "25.50", "10.00"],
    }).to_csv(input_path, index=False)

    config_df = pd.DataFrame([
        {"DATASET_NM": "WIDGETS", "CLMN_NM": "Widget Id", "DQ_FUNCTION_NM": "apply_char_length_alphanumeric_check",
         "DQ_EXPRESSION": json.dumps({"char_length": [6, 6]}), "IS_ACTIVE": "Y"},
    ])
    config_path = tmp_path / "config.csv"
    config_df.to_csv(config_path, index=False)

    return {
        "input_path": input_path,
        "config_path": config_path,
        "passed_dir": tmp_path / "passed",
        "error_dir": tmp_path / "dq_error",
        "log_dir": tmp_path / "logs",
    }


def test_run_dq_pipeline_routes_passed_and_failed_to_separate_folders(mini_project):
    summary = run_dq_pipeline(
        input_path=mini_project["input_path"],
        config_path=mini_project["config_path"],
        passed_dir=mini_project["passed_dir"],
        dq_error_dir=mini_project["error_dir"],
        log_dir=mini_project["log_dir"],
    )

    assert summary["dataset"] == "WIDGETS"
    assert summary["total_rows"] == 3
    assert summary["passed_rows"] == 2
    assert summary["failed_rows"] == 1

    passed_files = list(mini_project["passed_dir"].glob("WIDGETS.csv"))
    error_files = list(mini_project["error_dir"].glob("WIDGETS_*.csv"))
    log_files = list(mini_project["log_dir"].glob("WIDGETS_*.json"))
    assert len(passed_files) == 1
    assert len(error_files) == 1
    assert len(log_files) == 1

    passed_df = pd.read_csv(passed_files[0])
    error_df = pd.read_csv(error_files[0])
    assert sorted(passed_df["Widget Id"].tolist()) == ["ABC123", "XYZ999"]
    assert error_df["Widget Id"].tolist() == ["BAD"]
    assert "Widget Id" in error_df.loc[0, "DQ_FAILED_COLUMNS"]

    with open(log_files[0]) as f:
        logged_summary = json.load(f)
    assert logged_summary["passed_rows"] == 2


def test_run_dq_pipeline_passed_file_overwrites_across_runs(mini_project):
    """
    Passed output is a current snapshot, not a run history: running the same
    dataset twice should leave exactly one WIDGETS.csv in passed_dir, not
    two timestamped files piling up.
    """
    run_dq_pipeline(
        input_path=mini_project["input_path"],
        config_path=mini_project["config_path"],
        passed_dir=mini_project["passed_dir"],
        dq_error_dir=mini_project["error_dir"],
        log_dir=mini_project["log_dir"],
    )
    run_dq_pipeline(
        input_path=mini_project["input_path"],
        config_path=mini_project["config_path"],
        passed_dir=mini_project["passed_dir"],
        dq_error_dir=mini_project["error_dir"],
        log_dir=mini_project["log_dir"],
    )

    passed_files = list(mini_project["passed_dir"].glob("WIDGETS*.csv"))
    assert [f.name for f in passed_files] == ["WIDGETS.csv"]


def test_run_dq_pipeline_explicit_dataset_override(mini_project):
    # rename the file so auto-inference would guess wrong, then override it
    misnamed_path = mini_project["input_path"].parent / "widget_extract_final.csv"
    mini_project["input_path"].rename(misnamed_path)

    summary = run_dq_pipeline(
        input_path=misnamed_path,
        config_path=mini_project["config_path"],
        passed_dir=mini_project["passed_dir"],
        dq_error_dir=mini_project["error_dir"],
        log_dir=mini_project["log_dir"],
        dataset_name="WIDGETS",
    )
    assert summary["dataset"] == "WIDGETS"
    assert summary["checks_applied"] == 1
