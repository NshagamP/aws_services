"""
main.py
=======
CLI entry point.

Two modes:

1. Batch mode (default, no --input given) -- reads the list of source
   files from data/input/input_files.py (INPUT_FILES) and the output
   folders from data/input/output.py (PASSED_DIR, FAILED_DIR, LOG_DIR),
   then runs every file in that list, writing into those folders. Add or
   remove a path in input_files.py to change what a run processes -- no
   command-line arguments needed for day-to-day use:

    python main.py

2. Single-file mode -- pass --input to run exactly one file, optionally
   overriding where it's read from/written to for that one run:

    python main.py --input data/input/customers-100.csv
    python main.py --input data/input/products_sample.csv --dataset PRODUCTS
    python main.py --input /any/path/orders.csv --config config/dq_rules_config.csv

Every run prints a JSON summary (row counts, per-check pass/fail, and the
output file paths) per file, and writes that same summary to its log folder.
"""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from src.pipeline import run_dq_batch, run_dq_pipeline  # noqa: E402


def main():
    parser = argparse.ArgumentParser(description="Run the Data Quality framework against one file or a batch.")
    parser.add_argument("--input", default=None,
                         help="Path to a single input file (CSV). Omit to run batch mode instead "
                              "(see --input-files/--output-config).")
    parser.add_argument("--config", default="config/dq_rules_config.py",
                         help="Path to the DQ rules config. Either a .py pointer file defining "
                              "DQ_RULES_CONFIG_PATH (default: config/dq_rules_config.py), or a direct "
                              "path to the rules .csv.")
    parser.add_argument("--dataset", default=None,
                         help="Logical dataset name to match in the config (default: inferred from the "
                              "filename). Single-file mode only.")
    parser.add_argument("--passed-dir", default="data/passed",
                         help="Folder for records that pass all checks. Single-file mode only.")
    parser.add_argument("--error-dir", default="data/dq_error",
                         help="Folder for records that fail any check. Single-file mode only.")
    parser.add_argument("--log-dir", default="logs",
                         help="Folder for JSON run summaries. Single-file mode only.")
    parser.add_argument("--input-files", default="data/input/input_files.py",
                         help="Batch mode: Python file defining INPUT_FILES (list of source file paths).")
    parser.add_argument("--output-config", default="data/input/output.py",
                         help="Batch mode: Python file defining PASSED_DIR, FAILED_DIR, LOG_DIR.")
    args = parser.parse_args()

    if args.input:
        summary = run_dq_pipeline(
            input_path=args.input,
            config_path=args.config,
            passed_dir=args.passed_dir,
            dq_error_dir=args.error_dir,
            log_dir=args.log_dir,
            dataset_name=args.dataset,
        )
        print(json.dumps(summary, indent=2, default=str))
        if summary["failed_rows"] > 0:
            sys.exit(1)  # non-zero exit so a scheduler/CI job can flag the DQ failure
        return

    summaries = run_dq_batch(
        input_files_path=args.input_files,
        output_config_path=args.output_config,
        config_path=args.config,
    )
    print(json.dumps(summaries, indent=2, default=str))
    if any(s["failed_rows"] > 0 for s in summaries):
        sys.exit(1)  # non-zero exit if any file in the batch had DQ failures


if __name__ == "__main__":
    main()
