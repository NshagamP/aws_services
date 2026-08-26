"""
pipeline.py
===========
Wires the pieces together for one file: read -> look up its DQ rules ->
run DataQuality.dq_load -> write passed/dq_error CSVs -> write a JSON run
summary. This is the part that changes if you swap CSV for another format,
or plug in a scheduler -- the DQ logic itself stays in dq_framework.py.
"""
import importlib.util
import json
import re
from datetime import datetime
from pathlib import Path

import pandas as pd

from src.config_loader import load_dq_config, get_rules_for_dataset
from src.dq_framework import DataQuality


def infer_dataset_name(input_path: str) -> str:
    """
    Maps a physical filename to the logical DATASET_NM used in the config,
    by stripping a trailing batch number / date suffix and the extension.
    "customers-100.csv" -> "CUSTOMERS", "orders_20260101.csv" -> "ORDERS".
    Pass --dataset explicitly on the CLI if a file doesn't follow this
    pattern, or if you want to point two different files at the same rules.
    """
    stem = Path(input_path).stem
    stem = re.sub(r"[-_]?\d+$", "", stem)
    return (stem or Path(input_path).stem).upper()


def run_dq_pipeline(input_path: str, config_path: str, passed_dir: str,
                     dq_error_dir: str, log_dir: str, dataset_name: str = None) -> dict:
    """
    Runs the full DQ pipeline for a single input file and returns the run
    summary dict (also written to log_dir as JSON).
    """
    input_path = Path(input_path)
    dataset_name = dataset_name or infer_dataset_name(input_path)

    # Raw layer: every column comes in as text. Casting to target types is a
    # separate, later concern -- DQ checks run on the as-received values.
    df = pd.read_csv(input_path, dtype=str).fillna("")

    config_df = load_dq_config(resolve_dq_rules_config_path(config_path))
    rules = get_rules_for_dataset(config_df, dataset_name)

    dq = DataQuality()
    result = dq.dq_load(df, dataset_name, rules)

    for directory in (passed_dir, dq_error_dir, log_dir):
        Path(directory).mkdir(parents=True, exist_ok=True)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    # Passed output is a current snapshot, not a history -- one fixed file
    # per dataset that each run overwrites, rather than piling up a new
    # timestamped file every run. dq_error and logs stay timestamped: they're
    # meant as a per-run trail (what failed and when, one summary per run).
    passed_path = Path(passed_dir) / f"{dataset_name}.csv"
    error_path = Path(dq_error_dir) / f"{dataset_name}_{timestamp}.csv"
    log_path = Path(log_dir) / f"{dataset_name}_{timestamp}.json"

    result["passed_df"].to_csv(passed_path, index=False)

    # Only write the dq_error file when there's actually something to put in
    # it -- an empty file per clean run would just be noise in that folder.
    error_file = None
    if len(result["failed_df"]) > 0:
        result["failed_df"].to_csv(error_path, index=False)
        error_file = str(error_path)

    summary = result["summary"]
    summary["source_file"] = str(input_path)
    summary["passed_file"] = str(passed_path)
    summary["error_file"] = error_file
    summary["run_ts"] = timestamp

    with open(log_path, "w") as f:
        json.dump(summary, f, indent=2, default=str)
    summary["log_file"] = str(log_path)

    return summary


def _load_module_from_path(module_name: str, file_path: Path):
    """Loads a plain .py file as a module without it needing to sit on sys.path."""
    spec = importlib.util.spec_from_file_location(module_name, file_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def resolve_dq_rules_config_path(config_path: str) -> str:
    """
    Resolves the actual DQ rules CSV path to load.

    If `config_path` points to a .py file (e.g. config/dq_rules_config.py),
    it's loaded as a module and its DQ_RULES_CONFIG_PATH attribute is
    returned -- this is the indirection that lets the rules CSV live
    anywhere on disk without touching any other code. Otherwise
    `config_path` is assumed to already be a direct path to the CSV and is
    returned unchanged (keeps --config <some>.csv working for one-off runs
    and existing tests that pass a CSV path straight through).
    """
    path = Path(config_path)
    if path.suffix.lower() != ".py":
        return str(path)

    if not path.exists():
        raise FileNotFoundError(f"DQ rules config pointer file not found: {path}")

    module = _load_module_from_path("dq_rules_config_pointer", path)
    rules_path = getattr(module, "DQ_RULES_CONFIG_PATH", None)
    if not rules_path:
        raise ValueError(f"{path} must define DQ_RULES_CONFIG_PATH.")
    return rules_path


def load_batch_paths(input_files_path: str, output_config_path: str) -> tuple:
    """
    Reads the two plain-Python batch config files:
        input_files_path   -- must define INPUT_FILES: a non-empty list of
                               source file paths (absolute or relative).
        output_config_path -- must define PASSED_DIR, FAILED_DIR, LOG_DIR
                               (folder paths the batch run writes into).
    Returns (input_files, passed_dir, failed_dir, log_dir).
    """
    input_files_path = Path(input_files_path)
    output_config_path = Path(output_config_path)
    if not input_files_path.exists():
        raise FileNotFoundError(f"Batch input file list not found: {input_files_path}")
    if not output_config_path.exists():
        raise FileNotFoundError(f"Batch output config not found: {output_config_path}")

    input_module = _load_module_from_path("dq_batch_input_files", input_files_path)
    output_module = _load_module_from_path("dq_batch_output_config", output_config_path)

    input_files = getattr(input_module, "INPUT_FILES", None)
    if not isinstance(input_files, list) or not input_files:
        raise ValueError(f"{input_files_path} must define a non-empty INPUT_FILES list.")

    missing = [attr for attr in ("PASSED_DIR", "FAILED_DIR", "LOG_DIR") if not getattr(output_module, attr, None)]
    if missing:
        raise ValueError(f"{output_config_path} must define {missing}.")

    return input_files, output_module.PASSED_DIR, output_module.FAILED_DIR, output_module.LOG_DIR


def run_dq_batch(input_files_path: str, output_config_path: str, config_path: str) -> list:
    """
    Runs run_dq_pipeline once per path listed in INPUT_FILES (input_files.py),
    writing every file's passed/failed/log output into the folders declared
    in output.py. Returns the list of per-file summary dicts, in the same
    order as INPUT_FILES.
    """
    input_files, passed_dir, failed_dir, log_dir = load_batch_paths(input_files_path, output_config_path)

    summaries = []
    for input_path in input_files:
        summary = run_dq_pipeline(
            input_path=input_path,
            config_path=config_path,
            passed_dir=passed_dir,
            dq_error_dir=failed_dir,
            log_dir=log_dir,
        )
        summaries.append(summary)
    return summaries
