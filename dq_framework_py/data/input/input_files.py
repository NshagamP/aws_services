"""
input_files.py
===============
List of source file paths the DQ framework processes in batch mode
(`python main.py`, no --input). Each entry can be an absolute path
anywhere on disk, or a path relative to the project root.

The dataset each file is checked against is still inferred from its
filename (or overridden via config/dq_rules_config.csv rows) exactly as
in single-file mode -- see src/pipeline.py's infer_dataset_name.

To add or remove a file from the batch run, just edit this list --
no other code changes needed.
"""

INPUT_FILES = [
    r"C:\MyData\Nag\Work\Courses\CSV_Files\iso10383_mic.csv",
    r"C:\MyData\Nag\Work\Courses\CSV_Files\titanic.csv",
    r"C:\MyData\Nag\Work\Courses\CSV_Files\taxis.csv",
    r"C:\MyData\Nag\Work\Courses\CSV_Files\dowjones.csv",
    r"C:\MyData\Nag\Work\Courses\CSV_Files\healthexp.csv",
]
