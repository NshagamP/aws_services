"""
================================================================
 DATA PIPELINE  —  Object-Oriented Design (Local I/O Only)
 Classes:
   PipelineConfig   — all settings in one place
   Logger           — logging setup (singleton)
   AuditRecord      — typed data holder for run stats
   AuditLogger      — read/write audit CSV
   EmailAlerter     — failure & summary emails
   DataReader       — read CSV files from local folder
   DQEngine         — 10 data quality rules
   DataTransformer  — cleaning & enrichment
   ParquetWriter    — write parquet to local output folder
   FileProcessor    — orchestrates one CSV file end-to-end
   Pipeline         — orchestrates all files
================================================================
"""

from __future__ import annotations

import os
import glob
import logging
import smtplib
import traceback
from dataclasses import dataclass, field
from datetime import datetime
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Optional

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


# ================================================================
# 1. PipelineConfig  — single source of truth for all settings
# ================================================================
@dataclass
class PipelineConfig:
    """
    All pipeline configuration in one dataclass.
    Override any field when instantiating:
        cfg = PipelineConfig(job_name="MY_JOB", input_folder="./data/in")
    """

    # ── Job ───────────────────────────────────────────────────
    job_name:      str   = "CSV_TO_PARQUET_PIPELINE"
    input_folder:  str   = "./input"          # folder containing source CSV files
    output_folder: str   = "./output/parquet" # folder for output parquet files
    audit_file:    str   = "./audit/audit_log.csv"
    log_file:      str   = "./logs/pipeline.log"

    # ── DQ thresholds ─────────────────────────────────────────
    max_null_pct:  float = 0.30   # R6: warn if column null% exceeds this
    min_rows:      int   = 1      # R10: minimum expected rows per file

    # ── Email alerts ──────────────────────────────────────────
    email_enabled:    bool      = True
    smtp_host:        str       = "smtp.gmail.com"
    smtp_port:        int       = 587
    smtp_user:        str       = field(default_factory=lambda: os.getenv("SMTP_USER",     ""))
    smtp_password:    str       = field(default_factory=lambda: os.getenv("SMTP_PASSWORD", ""))
    email_from:       str       = field(default_factory=lambda: os.getenv("SMTP_USER",     ""))
    email_to:         list[str] = field(default_factory=lambda: ["recipient@example.com"])
    email_on_fail:    bool      = True   # send alert immediately when a file fails
    email_on_success: bool      = True   # send summary after all files complete


# ================================================================
# 2. Logger  — singleton, initialised once, used everywhere
# ================================================================
class Logger:
    """
    Singleton application logger.
    Call Logger.setup(config) once at startup, then
    Logger.get() anywhere to retrieve the same instance.
    """
    _instance: Optional[logging.Logger] = None

    @classmethod
    def setup(cls, config: PipelineConfig) -> logging.Logger:
        if cls._instance is not None:
            return cls._instance

        os.makedirs(os.path.dirname(config.log_file), exist_ok=True)
        logger = logging.getLogger("pipeline")
        logger.setLevel(logging.INFO)

        fmt = logging.Formatter("%(asctime)s | %(levelname)-8s | %(message)s")

        fh = logging.FileHandler(config.log_file)
        fh.setFormatter(fmt)

        sh = logging.StreamHandler()
        sh.setFormatter(fmt)

        logger.addHandler(fh)
        logger.addHandler(sh)
        cls._instance = logger
        return logger

    @classmethod
    def get(cls) -> logging.Logger:
        if cls._instance is None:
            raise RuntimeError("Call Logger.setup(config) before Logger.get().")
        return cls._instance


# ================================================================
# 3. AuditRecord  — typed data class for one file's run stats
# ================================================================
@dataclass
class AuditRecord:
    """
    Holds all statistics for a single file's pipeline run.
    Serialisable to dict for CSV persistence.
    """
    job_name:        str
    file_name:       str
    run_timestamp:   str
    read_count:      int = 0
    dq_passed_count: int = 0
    dq_failed_count: int = 0
    target_count:    int = 0
    parquet_path:    str = ""   # local path of the output parquet file
    status:          str = "SUCCESS"
    error_message:   str = ""

    def to_dict(self) -> dict:
        return {
            "job_name":        self.job_name,
            "file_name":       self.file_name,
            "run_timestamp":   self.run_timestamp,
            "read_count":      self.read_count,
            "dq_passed_count": self.dq_passed_count,
            "dq_failed_count": self.dq_failed_count,
            "target_count":    self.target_count,
            "parquet_path":    self.parquet_path,
            "status":          self.status,
            "error_message":   self.error_message,
        }


# ================================================================
# 4. AuditLogger  — persists AuditRecords to a local CSV file
# ================================================================
class AuditLogger:
    """
    Appends one AuditRecord row per file run to the audit CSV.
    Creates the file (with headers) on first write.
    """

    def __init__(self, config: PipelineConfig):
        self.config = config
        self.log    = Logger.get()
        os.makedirs(os.path.dirname(config.audit_file), exist_ok=True)

    def write(self, record: AuditRecord) -> None:
        path         = self.config.audit_file
        write_header = not os.path.exists(path)
        pd.DataFrame([record.to_dict()]).to_csv(
            path, mode="a", header=write_header, index=False
        )
        self.log.info(f"  📋 Audit updated → {path}")

    def read_all(self) -> pd.DataFrame:
        path = self.config.audit_file
        return pd.read_csv(path) if os.path.exists(path) else pd.DataFrame()

    def tail(self, n: int) -> pd.DataFrame:
        return self.read_all().tail(n)


# ================================================================
# 5. EmailAlerter  — sends HTML failure & summary emails
# ================================================================
class EmailAlerter:
    """
    Sends two types of email:
      • send_failure()  — triggered immediately when a file fails
      • send_summary()  — triggered once after all files complete
    Skips silently if email_enabled=False or SMTP credentials missing.
    """

    def __init__(self, config: PipelineConfig):
        self.config = config
        self.log    = Logger.get()

    # ── internal SMTP send ────────────────────────────────────
    def _send(self, subject: str, html_body: str) -> None:
        if not self.config.email_enabled:
            return
        try:
            msg            = MIMEMultipart("alternative")
            msg["Subject"] = subject
            msg["From"]    = self.config.email_from
            msg["To"]      = ", ".join(self.config.email_to)
            msg.attach(MIMEText(html_body, "html"))

            with smtplib.SMTP(self.config.smtp_host, self.config.smtp_port) as srv:
                srv.ehlo()
                srv.starttls()
                srv.login(self.config.smtp_user, self.config.smtp_password)
                srv.sendmail(
                    self.config.email_from,
                    self.config.email_to,
                    msg.as_string(),
                )
            self.log.info(f"  📧 Email sent → {self.config.email_to}")
        except Exception as exc:
            self.log.warning(f"  ⚠️  Email send failed: {exc}")

    # ── failure alert ─────────────────────────────────────────
    def send_failure(self, record: AuditRecord, error: str) -> None:
        if not self.config.email_on_fail:
            return
        subject = f"🚨 Pipeline FAILED | {record.job_name} | {record.file_name}"
        html = f"""
        <html><body style="font-family:Arial,sans-serif;padding:20px">
        <h2 style="color:#c0392b">Pipeline Failure Alert</h2>
        <table border="1" cellpadding="8" cellspacing="0"
               style="border-collapse:collapse;width:600px">
          <tr style="background:#f2f2f2"><td><b>Job Name</b></td><td>{record.job_name}</td></tr>
          <tr><td><b>File</b></td><td>{record.file_name}</td></tr>
          <tr style="background:#f2f2f2"><td><b>Timestamp</b></td><td>{record.run_timestamp}</td></tr>
          <tr><td><b>Read Count</b></td><td>{record.read_count:,}</td></tr>
          <tr style="background:#f2f2f2"><td><b>DQ Passed</b></td><td>{record.dq_passed_count:,}</td></tr>
          <tr><td><b>DQ Failed</b></td><td>{record.dq_failed_count:,}</td></tr>
          <tr style="background:#ffe0e0">
            <td><b>Error</b></td>
            <td style="color:red"><pre>{error}</pre></td>
          </tr>
        </table>
        <p>Check log: <code>{self.config.log_file}</code></p>
        <p>Check audit: <code>{self.config.audit_file}</code></p>
        </body></html>
        """
        self._send(subject, html)

    # ── pipeline summary email ────────────────────────────────
    def send_summary(self, records: list[AuditRecord]) -> None:
        if not self.config.email_on_success:
            return
        total     = len(records)
        succeeded = sum(1 for r in records if r.status == "SUCCESS")
        failed    = total - succeeded
        color     = "#27ae60" if failed == 0 else "#e67e22"

        rows_html = "".join(
            f"""<tr>
              <td>{r.file_name}</td>
              <td style="text-align:center">{r.read_count:,}</td>
              <td style="text-align:center">{r.dq_passed_count:,}</td>
              <td style="text-align:center">{r.dq_failed_count:,}</td>
              <td style="text-align:center">{r.target_count:,}</td>
              <td style="text-align:center">{r.parquet_path}</td>
              <td style="text-align:center;color:{'green' if r.status=='SUCCESS' else 'red'};
                  font-weight:bold">{r.status}</td>
            </tr>"""
            for r in records
        )
        subject = (
            f"📊 Pipeline Summary | {self.config.job_name} "
            f"| {succeeded}/{total} Success"
        )
        html = f"""
        <html><body style="font-family:Arial,sans-serif;padding:20px">
        <h2 style="color:{color}">Pipeline Run Summary</h2>
        <p>
          <b>Job:</b> {self.config.job_name} &nbsp;|&nbsp;
          <b>Files:</b> {total} &nbsp;|&nbsp;
          <b>Succeeded:</b> {succeeded} &nbsp;|&nbsp;
          <b>Failed:</b> {failed}
        </p>
        <table border="1" cellpadding="8" cellspacing="0"
               style="border-collapse:collapse;width:900px">
          <tr style="background:#2c3e50;color:white;text-align:center">
            <th>File</th><th>Read</th><th>DQ Pass</th>
            <th>DQ Fail</th><th>Target</th><th>Parquet Path</th><th>Status</th>
          </tr>
          {rows_html}
        </table>
        <p>Audit log: <code>{self.config.audit_file}</code></p>
        </body></html>
        """
        self._send(subject, html)


# ================================================================
# 6. DataReader  — discovers and reads local CSV files
# ================================================================
class DataReader:
    """
    Reads CSV files from the configured input folder.
    list_csv_files() returns all *.csv paths sorted alphabetically.
    read_csv()       returns a validated DataFrame.
    """

    def __init__(self, config: PipelineConfig):
        self.config = config
        self.log    = Logger.get()

    def list_csv_files(self) -> list[str]:
        pattern = os.path.join(self.config.input_folder, "*.csv")
        files   = sorted(glob.glob(pattern))
        self.log.info(
            f"  📁 Found {len(files)} CSV file(s) in '{self.config.input_folder}'"
        )
        return files

    def read_csv(self, path: str) -> pd.DataFrame:
        self.log.info(f"  📂 Reading → {path}")
        df = pd.read_csv(path)
        self.log.info(f"  📂 Loaded {len(df):,} rows × {len(df.columns)} columns")
        if len(df) == 0:
            raise ValueError(f"CSV file is empty: {path}")
        return df


# ================================================================
# 7. DQResult  — output container returned by DQEngine
# ================================================================
@dataclass
class DQResult:
    passed_df:    pd.DataFrame
    failed_df:    pd.DataFrame
    passed_count: int
    failed_count: int
    rule_summary: dict


# ================================================================
# 8. DQEngine  — applies 10 data quality rules
# ================================================================
class DQEngine:
    """
    Applies 10 DQ rules row-by-row (or file-level where noted).
    Returns a DQResult with passed/failed DataFrames and a summary dict.

    Rules
    ─────
    R1   No completely empty rows
    R2   No full-row duplicates
    R3   Primary key (first column) must not be null
    R4   Numeric columns must be non-negative
    R5   Date columns (name contains 'date') must be parseable
    R6   Column null % must not exceed max_null_pct  [file-level warning]
    R7   String columns must not be blank/whitespace only
    R8   Primary key must be unique (catches PK-only dupes missed by R2)
    R9   Numeric outliers flagged when value > mean ± 3 std deviations
    R10  File must have at least min_rows rows             [file-level gate]
    """

    def __init__(self, config: PipelineConfig):
        self.config = config
        self.log    = Logger.get()

    def run(self, df: pd.DataFrame, file_name: str) -> DQResult:
        self.log.info(f"  🔍 DQ Engine running on '{file_name}'")

        failed_mask  = pd.Series(False, index=df.index)
        fail_reasons = pd.Series("",    index=df.index)
        summary      = {}
        pk_col       = df.columns[0]

        # ── R1: completely empty rows ─────────────────────────
        r1 = df.isnull().all(axis=1)
        failed_mask, fail_reasons = self._flag(failed_mask, fail_reasons, r1, "[R1:EmptyRow]")
        summary["R1_empty_rows"] = int(r1.sum())
        self.log.info(f"    R1  Empty rows          : {r1.sum():>5}")

        # ── R2: full-row duplicates ───────────────────────────
        r2 = df.duplicated(keep="first")
        failed_mask, fail_reasons = self._flag(failed_mask, fail_reasons, r2, "[R2:FullDupe]")
        summary["R2_full_dupes"] = int(r2.sum())
        self.log.info(f"    R2  Full duplicates     : {r2.sum():>5}")

        # ── R3: null primary key ──────────────────────────────
        r3 = df[pk_col].isnull()
        failed_mask, fail_reasons = self._flag(failed_mask, fail_reasons, r3, f"[R3:NullPK({pk_col})]")
        summary["R3_null_pk"] = int(r3.sum())
        self.log.info(f"    R3  Null PK             : {r3.sum():>5}")

        # ── R4: negative numeric values ───────────────────────
        num_cols = df.select_dtypes(include="number").columns
        r4_total = 0
        for col in num_cols:
            neg = df[col].notna() & (df[col] < 0)
            failed_mask, fail_reasons = self._flag(failed_mask, fail_reasons, neg, f"[R4:Neg({col})]")
            r4_total += int(neg.sum())
        summary["R4_negatives"] = r4_total
        self.log.info(f"    R4  Negative values     : {r4_total:>5}")

        # ── R5: unparseable date columns ──────────────────────
        date_cols = [c for c in df.columns if "date" in c.lower()]
        r5_total  = 0
        for col in date_cols:
            bad = df[col].apply(
                lambda v: False if pd.isna(v)
                else pd.isna(pd.to_datetime(v, errors="coerce"))
            )
            failed_mask, fail_reasons = self._flag(failed_mask, fail_reasons, bad, f"[R5:BadDate({col})]")
            r5_total += int(bad.sum())
        summary["R5_bad_dates"] = r5_total
        self.log.info(f"    R5  Unparseable dates   : {r5_total:>5}")

        # ── R6: high null % per column  (file-level warning) ──
        high_null = [
            col for col in df.columns
            if df[col].isnull().mean() > self.config.max_null_pct
        ]
        summary["R6_high_null_cols"] = high_null
        for col in high_null:
            self.log.warning(
                f"    R6  ⚠️  '{col}' null% = "
                f"{df[col].isnull().mean():.0%}  "
                f"(threshold {self.config.max_null_pct:.0%})"
            )

        # ── R7: blank / whitespace-only strings ───────────────
        str_cols = df.select_dtypes(include="object").columns
        r7_total = 0
        for col in str_cols:
            blank = df[col].apply(lambda v: isinstance(v, str) and v.strip() == "")
            failed_mask, fail_reasons = self._flag(failed_mask, fail_reasons, blank, f"[R7:Blank({col})]")
            r7_total += int(blank.sum())
        summary["R7_blank_strings"] = r7_total
        self.log.info(f"    R7  Blank strings       : {r7_total:>5}")

        # ── R8: PK-only duplicates (not already in R2) ────────
        r8 = df.duplicated(subset=[pk_col], keep="first") & ~r2
        failed_mask, fail_reasons = self._flag(failed_mask, fail_reasons, r8, f"[R8:DupePK({pk_col})]")
        summary["R8_dup_pk"] = int(r8.sum())
        self.log.info(f"    R8  Duplicate PK only   : {r8.sum():>5}")

        # ── R9: numeric outliers (mean ± 3σ) ─────────────────
        r9_total = 0
        for col in num_cols:
            series = df[col].dropna()
            if len(series) < 10:
                continue
            mean, std = series.mean(), series.std()
            if std == 0:
                continue
            outlier = df[col].notna() & (
                (df[col] > mean + 3 * std) | (df[col] < mean - 3 * std)
            )
            failed_mask, fail_reasons = self._flag(
                failed_mask, fail_reasons, outlier, f"[R9:Outlier({col})]"
            )
            r9_total += int(outlier.sum())
        summary["R9_outliers"] = r9_total
        self.log.info(f"    R9  Outliers ±3σ        : {r9_total:>5}")

        # ── R10: minimum row count  (file-level gate) ─────────
        r10_fail = len(df) < self.config.min_rows
        summary["R10_min_rows_fail"] = r10_fail
        self.log.info(
            f"    R10 Min row count ({self.config.min_rows:,}): "
            f"{'FAIL ❌' if r10_fail else 'PASS ✅'}"
        )

        # ── Build result ──────────────────────────────────────
        passed_df = df[~failed_mask].copy()
        failed_df = df[failed_mask].copy()
        failed_df["dq_fail_reason"] = fail_reasons[failed_mask].values

        self.log.info(
            f"  ✅ DQ done → Passed: {len(passed_df):,}  "
            f"Failed: {len(failed_df):,}"
        )
        return DQResult(
            passed_df    = passed_df,
            failed_df    = failed_df,
            passed_count = len(passed_df),
            failed_count = len(failed_df),
            rule_summary = summary,
        )

    @staticmethod
    def _flag(
        failed_mask:  pd.Series,
        fail_reasons: pd.Series,
        rule_mask:    pd.Series,
        tag:          str,
    ) -> tuple[pd.Series, pd.Series]:
        """Apply one rule mask: update the global failed_mask and append tag."""
        fail_reasons[rule_mask] += tag + " "
        failed_mask |= rule_mask
        return failed_mask, fail_reasons


# ================================================================
# 9. DataTransformer  — cleans and enriches DQ-passed rows
# ================================================================
class DataTransformer:
    """
    Applies a standard set of transformations to the DQ-passed
    DataFrame before writing to parquet.

    Steps applied (in order):
      1. Standardise column names  (lowercase, underscores)
      2. Strip leading/trailing whitespace from strings
      3. Title-case name/city/state/country/region columns
      4. Parse date columns to datetime
      5. Fill nulls   (numeric → 0,  string → 'UNKNOWN')
      6. Add pipeline metadata columns
    """

    def __init__(self, config: PipelineConfig):
        self.config = config
        self.log    = Logger.get()

    def transform(self, df: pd.DataFrame, source_file: str) -> pd.DataFrame:
        self.log.info("  🔧 Applying transformations ...")
        df = df.copy()
        df = self._standardise_columns(df)
        df = self._strip_strings(df)
        df = self._title_case_names(df)
        df = self._parse_dates(df)
        df = self._fill_nulls(df)
        df = self._add_metadata(df, source_file)
        self.log.info(f"  🔧 Done. Output columns: {list(df.columns)}")
        return df

    # ── private transformation steps ─────────────────────────
    def _standardise_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        df.columns = (
            df.columns
            .str.strip()
            .str.lower()
            .str.replace(r"[\s\-]+", "_", regex=True)
            .str.replace(r"[^\w]",   "",  regex=True)
        )
        return df

    def _strip_strings(self, df: pd.DataFrame) -> pd.DataFrame:
        for col in df.select_dtypes(include="object").columns:
            df[col] = df[col].str.strip()
        return df

    def _title_case_names(self, df: pd.DataFrame) -> pd.DataFrame:
        keywords = ("name", "city", "state", "country", "region")
        for col in df.columns:
            if any(k in col for k in keywords):
                df[col] = df[col].str.title()
        return df

    def _parse_dates(self, df: pd.DataFrame) -> pd.DataFrame:
        for col in [c for c in df.columns if "date" in c]:
            try:
                df[col] = pd.to_datetime(df[col], errors="coerce")
            except Exception:
                pass
        return df

    def _fill_nulls(self, df: pd.DataFrame) -> pd.DataFrame:
        for col in df.select_dtypes(include="number").columns:
            df[col] = df[col].fillna(0)
        for col in df.select_dtypes(include="object").columns:
            df[col] = df[col].fillna("UNKNOWN")
        return df

    def _add_metadata(self, df: pd.DataFrame, source_file: str) -> pd.DataFrame:
        df["_pipeline_job"]   = self.config.job_name
        df["_source_file"]    = os.path.basename(source_file)
        df["_load_timestamp"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        return df


# ================================================================
# 10. ParquetWriter  — writes DataFrame to local Parquet file
# ================================================================
class ParquetWriter:
    """
    Writes a Snappy-compressed Parquet file to the output folder.
    File is named  <source_stem>_<YYYYMMDD_HHMMSS>.parquet
    Returns the absolute path of the written file.
    """

    def __init__(self, config: PipelineConfig):
        self.config = config
        self.log    = Logger.get()
        os.makedirs(config.output_folder, exist_ok=True)

    def write(self, df: pd.DataFrame, source_file: str) -> str:
        stem     = os.path.splitext(os.path.basename(source_file))[0]
        ts       = datetime.now().strftime("%Y%m%d_%H%M%S")
        out_path = os.path.join(self.config.output_folder, f"{stem}_{ts}.parquet")

        table = pa.Table.from_pandas(df, preserve_index=False)
        pq.write_table(table, out_path, compression="snappy")

        self.log.info(f"  📦 Parquet written → {out_path}  ({len(df):,} rows)")
        return out_path


# ================================================================
# 11. FileProcessor  — end-to-end lifecycle for one CSV file
# ================================================================
class FileProcessor:
    """
    Coordinates the full pipeline for a single CSV file:
      Step 1  Read CSV            (DataReader)
      Step 2  Run DQ rules        (DQEngine)
      Step 3  Save failed rows    (local CSV)
      Step 4  Transform data      (DataTransformer)
      Step 5  Write Parquet       (ParquetWriter)
      Step 6  Write audit record  (AuditLogger)
    Returns an AuditRecord for the caller to collect.
    """

    def __init__(
        self,
        config:      PipelineConfig,
        reader:      DataReader,
        dq_engine:   DQEngine,
        transformer: DataTransformer,
        writer:      ParquetWriter,
        audit:       AuditLogger,
        alerter:     EmailAlerter,
    ):
        self.config      = config
        self.reader      = reader
        self.dq_engine   = dq_engine
        self.transformer = transformer
        self.writer      = writer
        self.audit       = audit
        self.alerter     = alerter
        self.log         = Logger.get()

    def process(self, csv_path: str) -> AuditRecord:
        file_name  = os.path.basename(csv_path)
        start_time = datetime.now()

        self.log.info(f"\n{'='*60}")
        self.log.info(f"  FILE : {file_name}")
        self.log.info(f"{'='*60}")

        record = AuditRecord(
            job_name      = self.config.job_name,
            file_name     = file_name,
            run_timestamp = start_time.strftime("%Y-%m-%d %H:%M:%S"),
        )

        try:
            # Step 1 – Read
            df_raw            = self.reader.read_csv(csv_path)
            record.read_count = len(df_raw)

            # Step 2 – DQ
            dq_result              = self.dq_engine.run(df_raw, file_name)
            record.dq_passed_count = dq_result.passed_count
            record.dq_failed_count = dq_result.failed_count

            # Step 3 – Save DQ failures locally
            self._save_dq_failures(dq_result.failed_df, file_name)

            # File-level gates
            if dq_result.rule_summary.get("R10_min_rows_fail"):
                raise ValueError(
                    f"File has fewer than {self.config.min_rows} row(s). "
                    "Aborting load."
                )
            if dq_result.passed_count == 0:
                raise ValueError("All rows failed DQ checks. Nothing to write.")

            # Step 4 – Transform
            df_final = self.transformer.transform(dq_result.passed_df, csv_path)

            # Step 5 – Write Parquet
            record.parquet_path = self.writer.write(df_final, csv_path)
            record.target_count = len(df_final)
            record.status       = "SUCCESS"

            self.log.info(
                f"  ✅ SUCCESS | read={record.read_count:,}  "
                f"dq_pass={record.dq_passed_count:,}  "
                f"dq_fail={record.dq_failed_count:,}  "
                f"target={record.target_count:,}"
            )

        except Exception as exc:
            self.log.error(f"  ❌ FAILED | {exc}\n{traceback.format_exc()}")
            record.status        = "FAILED"
            record.error_message = str(exc)
            self.alerter.send_failure(record, str(exc))

        # Step 6 – Audit
        self.audit.write(record)
        return record

    def _save_dq_failures(self, failed_df: pd.DataFrame, file_name: str) -> None:
        """Save DQ-rejected rows to audit/dq_failures/ for investigation."""
        if failed_df.empty:
            return
        fail_dir  = os.path.join(os.path.dirname(self.config.audit_file), "dq_failures")
        os.makedirs(fail_dir, exist_ok=True)
        fail_path = os.path.join(fail_dir, f"dq_failed_{file_name}")
        failed_df.to_csv(fail_path, index=False)
        self.log.warning(
            f"  ⚠️  {len(failed_df):,} DQ-rejected row(s) saved → {fail_path}"
        )


# ================================================================
# 12. Pipeline  — top-level orchestrator, wires all classes
# ================================================================
class Pipeline:
    """
    Entry point for the entire pipeline.

    Responsibilities:
      • Instantiate and wire all component classes
      • Discover CSV files in the input folder
      • Hand each file to FileProcessor
      • Print audit table to console
      • Send summary email

    Usage:
        config   = PipelineConfig(job_name="SALES_LOAD")
        pipeline = Pipeline(config)
        records  = pipeline.run()
    """

    def __init__(self, config: PipelineConfig):
        self.config = config
        self.log    = Logger.setup(config)

        # Ensure output directories exist
        os.makedirs(config.input_folder,                    exist_ok=True)
        os.makedirs(config.output_folder,                   exist_ok=True)
        os.makedirs(os.path.dirname(config.audit_file),     exist_ok=True)

        # Instantiate components
        self.audit_logger = AuditLogger(config)
        self.alerter      = EmailAlerter(config)
        self.reader       = DataReader(config)
        self.dq_engine    = DQEngine(config)
        self.transformer  = DataTransformer(config)
        self.writer       = ParquetWriter(config)

        self.processor = FileProcessor(
            config      = config,
            reader      = self.reader,
            dq_engine   = self.dq_engine,
            transformer = self.transformer,
            writer      = self.writer,
            audit       = self.audit_logger,
            alerter     = self.alerter,
        )

    def run(self) -> list[AuditRecord]:
        self.log.info("╔════════════════════════════════════════════════╗")
        self.log.info("║   DATA PIPELINE (OOP)  —  START                ║")
        self.log.info("╚════════════════════════════════════════════════╝")

        csv_files = self.reader.list_csv_files()
        if not csv_files:
            self.log.warning(
                f"No CSV files found in '{self.config.input_folder}'. Exiting."
            )
            return []

        self.log.info(f"  {len(csv_files)} file(s) to process\n")

        records: list[AuditRecord] = []
        for csv_path in csv_files:
            record = self.processor.process(csv_path)
            records.append(record)

        self._print_summary(records)
        self.alerter.send_summary(records)
        return records

    def _print_summary(self, records: list[AuditRecord]) -> None:
        self.log.info("\n╔════════════════════════════════════════════════╗")
        self.log.info("║   PIPELINE COMPLETE                            ║")
        self.log.info("╚════════════════════════════════════════════════╝")

        df = pd.DataFrame([r.to_dict() for r in records])
        sep = "=" * 110
        print(f"\n{sep}\nAUDIT SUMMARY\n{sep}")
        print(df.to_string(index=False))
        print(sep)

        total     = len(records)
        succeeded = sum(1 for r in records if r.status == "SUCCESS")
        self.log.info(
            f"  Total: {total} | Success: {succeeded} | Failed: {total - succeeded}"
        )


# ================================================================
# ENTRY POINT
# ================================================================
if __name__ == "__main__":

    config = PipelineConfig(
        job_name      = "CSV_TO_PARQUET_PIPELINE",
        input_folder  = "./input",           # ← drop your CSV files here
        output_folder = "./output/parquet",  # ← parquet files written here
        audit_file    = "./audit/audit_log.csv",
        log_file      = "./logs/pipeline.log",

        # DQ thresholds
        max_null_pct  = 0.30,
        min_rows      = 1,

        # Email (set to False to disable)
        email_enabled    = True,
        email_on_fail    = True,
        email_on_success = True,
        # smtp_user / smtp_password read from env vars SMTP_USER / SMTP_PASSWORD
        email_to         = ["recipient@example.com"],
    )

    pipeline = Pipeline(config)
    pipeline.run()