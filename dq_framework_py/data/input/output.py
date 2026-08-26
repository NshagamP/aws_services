"""
output.py
=========
Output folder paths for batch mode (`python main.py`, no --input). The
framework creates these folders if they don't exist yet, and writes into
them per file processed (one CSV/JSON per file, per run, timestamped):

    PASSED_DIR -- rows that passed every configured check
    FAILED_DIR -- rows that failed at least one check (with the reason)
    LOG_DIR    -- one JSON run summary per file
"""

PASSED_DIR = r"C:\MyData\Nag\Work\Courses\Python_DQ_Framework\DQ_Output_files\Passed_Data"
FAILED_DIR = r"C:\MyData\Nag\Work\Courses\Python_DQ_Framework\DQ_Output_files\Failed_data"
LOG_DIR = r"C:\MyData\Nag\Work\Courses\Python_DQ_Framework\DQ_Output_files\logs"
