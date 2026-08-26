"""
dq_framework.py
================
Lightweight, config-driven Data Quality framework.

WHY THIS LOOKS DIFFERENT FROM THE ORIGINAL CLASS
-------------------------------------------------
The original `DataQuality` class was built against a Snowflake session
(`snowpark.Session`) and Snowflake-only plumbing: audit tables, error-log
tables, stored procedures, sequences. That works when the source and target
are Snowflake tables. It does not apply when the input is a local file
(CSV, etc.) and the output is "passed" / "dq_error" folders on disk.

So this version keeps the exact public interface the original class's own
docstring promised -- the six `apply_*_check` methods, `process_dq_checks`,
and `dq_load` -- and reimplements them on top of pandas so they actually run
against a flat file. Nothing Snowflake-specific is left in this file.
`apply_reg_exp_check` was added after the fact (it also existed in the
original class) for columns whose allowed character set is something other
than plain alphanumeric -- free text that also needs to allow spaces,
punctuation, etc.

CONTRACT SHARED BY EVERY apply_*_check METHOD
-----------------------------------------------
    check_fn(df, clmn_nm, dq_func_nm, **expression) -> df

    - Adds a boolean column   f"{clmn_nm}_{dq_func_nm}"   (True = passed)
    - Adds/updates a string column   f"ERR_MSG_TX_{clmn_nm}"   and appends a
      failure reason to it only when the check fails (multiple rules on the
      same column accumulate into the same error column, semicolon-joined).
    - Every check accepts `allowed_null` ("yes"/"no", default "yes"). When
      "yes", a null or blank (post-trim) value automatically passes -- the
      check asks "is this value well-formed *if present*". Set
      "allowed_null": "no" in the expression to also make the column
      mandatory.
"""
import re
from datetime import datetime

import numpy as np
import pandas as pd


class DataQuality:
    """
    A class to perform config-driven data quality checks on an input DataFrame.

    This class provides methods to:
        - apply_char_length_alphanumeric_check
        - apply_reg_exp_check
        - apply_char_length_numeric_check
        - apply_char_length_check
        - apply_date_format_check
        - apply_numeric_check
        - apply_decimal_check
        - process_dq_checks
        - dq_load
    """

    def __init__(self):
        pass

    # ------------------------------------------------------------------ #
    # internal helpers
    # ------------------------------------------------------------------ #
    @staticmethod
    def _to_str_series(series: pd.Series) -> pd.Series:
        """
        Stringify a column safely regardless of pandas dtype (object, the
        classic numpy dtype, or pandas 3's default string dtype all behave
        slightly differently under plain .astype(str) when NaN/None is
        present). Missing values become "", everything else is trimmed.
        """
        return series.map(lambda x: "" if pd.isna(x) else str(x)).str.strip()

    @staticmethod
    def _is_blank(series: pd.Series) -> pd.Series:
        """True where the raw value is null or, after trimming, empty."""
        return DataQuality._to_str_series(series) == ""

    @staticmethod
    def _record_result(df: pd.DataFrame, clmn_nm: str, dq_func_nm: str,
                        passed: pd.Series, fail_message: str) -> pd.DataFrame:
        """
        Writes the boolean result column and appends `fail_message` to the
        column's rolling error-message column wherever the check failed.
        """
        result_col = f"{clmn_nm}_{dq_func_nm}"
        err_col = f"ERR_MSG_TX_{clmn_nm}"

        df[result_col] = pd.Series(passed, index=df.index).astype(bool)
        if err_col not in df.columns:
            df[err_col] = ""

        fail_mask = ~df[result_col]
        df.loc[fail_mask, err_col] = df.loc[fail_mask, err_col].apply(
            lambda existing: f"{existing}; {fail_message}" if existing else fail_message
        )
        return df

    @staticmethod
    def _resolve_allow_null(kwargs: dict, default: bool = True) -> bool:
        """
        Resolves whether a blank/null value should automatically pass a
        check. Reads a single key, "allowed_null" -- only the strings "yes"
        or "no" are accepted (case-insensitive, e.g. "Yes"/"NO" are fine,
        but "y", "true", "1", or an actual bool are not -- an unrecognized
        value raises rather than being silently guessed at). If the key
        isn't present at all, `default` is used (True, everywhere in this
        framework, i.e. blanks pass unless a rule explicitly says "no").
        """
        if "allowed_null" not in kwargs:
            return default

        value = kwargs["allowed_null"]
        if isinstance(value, str):
            normalized = value.strip().lower()
            if normalized == "yes":
                return True
            if normalized == "no":
                return False

        raise ValueError(
            f"Invalid 'allowed_null' value {value!r}. Only \"yes\" or \"no\" are accepted."
        )

    @staticmethod
    def _get_char_length_bounds(clmn_nm: str, kwargs: dict) -> tuple:
        char_length = kwargs.get("char_length")
        if not (isinstance(char_length, (list, tuple)) and len(char_length) == 2):
            raise ValueError(
                f"Invalid 'char_length' for column '{clmn_nm}'. "
                f"Expected [min, max], got {char_length!r}."
            )
        return int(char_length[0]), int(char_length[1])

    def _char_length_charset_result(self, df: pd.DataFrame, clmn_nm: str, dq_func_nm: str,
                                     min_len: int, max_len: int, charset: str,
                                     allow_null: bool, fail_message: str) -> pd.DataFrame:
        """
        Shared engine behind every "length + allowed character set" check:
        apply_char_length_alphanumeric_check, apply_char_length_numeric_check,
        and apply_reg_exp_check all reduce to this with a different charset.
        `charset` is spliced directly into a regex character class ([...]),
        so it follows normal regex character-class rules (e.g. put a literal
        '-' first/last, escape '\\' as '\\\\' if you need a literal backslash).
        """
        pattern_str = f"^[{charset}]*$"
        values = self._to_str_series(df[clmn_nm])
        blank = values == ""
        length_ok = values.str.len().between(min_len, max_len)
        try:
            format_ok = values.str.match(pattern_str)
        except re.error as exc:
            raise ValueError(
                f"'reg_exp' for column '{clmn_nm}' produced an invalid character class "
                f"{pattern_str!r}: {exc}"
            ) from exc

        passed = np.where(blank, allow_null, length_ok & format_ok)
        return self._record_result(df, clmn_nm, dq_func_nm, passed, fail_message)

    # ------------------------------------------------------------------ #
    # 1. char length check (generic -- no character-set restriction)
    # ------------------------------------------------------------------ #
    def apply_char_length_check(self, df: pd.DataFrame, clmn_nm: str, dq_func_nm: str, **kwargs) -> pd.DataFrame:
        """
        Checks that the trimmed value of `clmn_nm` is between char_length[0]
        and char_length[1] characters long (inclusive). No character-set
        restriction -- use this for free-text fields like names or cities.

        kwargs:
            char_length: [min, max]   (required)
            allowed_null: "yes"/"no"  (default "yes" -- only these two strings are accepted)
        """
        min_len, max_len = self._get_char_length_bounds(clmn_nm, kwargs)
        allow_null = self._resolve_allow_null(kwargs)

        values = self._to_str_series(df[clmn_nm])
        blank = values == ""
        length_ok = values.str.len().between(min_len, max_len)

        passed = np.where(blank, allow_null, length_ok)
        msg = f"{clmn_nm} must be between {min_len} and {max_len} characters long"
        return self._record_result(df, clmn_nm, dq_func_nm, passed, msg)

    # ------------------------------------------------------------------ #
    # 2. char length + alphanumeric check
    # ------------------------------------------------------------------ #
    def apply_char_length_alphanumeric_check(self, df: pd.DataFrame, clmn_nm: str, dq_func_nm: str, **kwargs) -> pd.DataFrame:
        """
        Checks that the trimmed value of `clmn_nm` is between char_length[0]
        and char_length[1] characters long AND made up only of the allowed
        character set (default A-Za-z0-9). Use this for alphanumeric IDs.

        kwargs:
            char_length: [min, max]   (required)
            reg_exp:     str          (optional custom charset, default "A-Za-z0-9")
            allowed_null: "yes"/"no"  (default "yes" -- only these two strings are accepted)
        """
        min_len, max_len = self._get_char_length_bounds(clmn_nm, kwargs)
        allowed_charset = kwargs.get("reg_exp", "A-Za-z0-9")
        allow_null = self._resolve_allow_null(kwargs)

        msg = f"{clmn_nm} must be {min_len}-{max_len} alphanumeric characters ([{allowed_charset}])"
        return self._char_length_charset_result(
            df, clmn_nm, dq_func_nm, min_len, max_len, allowed_charset, allow_null, msg
        )

    # ------------------------------------------------------------------ #
    # 2b. char length + arbitrary custom character set
    # ------------------------------------------------------------------ #
    def apply_reg_exp_check(self, df: pd.DataFrame, clmn_nm: str, dq_func_nm: str, **kwargs) -> pd.DataFrame:
        """
        Checks that the trimmed value of `clmn_nm` is between char_length[0]
        and char_length[1] characters long AND made up only of the character
        set given in `reg_exp`. This is the general-purpose version of
        apply_char_length_alphanumeric_check for when the allowed set is
        something other than plain alphanumeric -- e.g. free-text fields
        that also need to allow spaces, punctuation, etc.

        `reg_exp` is spliced directly into a regex character class ([...]),
        so ordinary character-class rules apply: a literal '-' should sit
        first or last in the string, and a literal backslash needs to be
        written as "\\\\" (so it survives JSON parsing as a single '\\',
        which regex then reads as an escaped backslash) -- '\\_' alone
        parses as just an (redundantly) escaped '_', not a literal
        backslash plus underscore.

        kwargs:
            char_length: [min, max]   (required)
            reg_exp:     str          (required) -- e.g. "A-Za-z0-9 ,.&'-"
            allowed_null: "yes"/"no"  (default "yes" -- only these two strings are accepted)
        """
        min_len, max_len = self._get_char_length_bounds(clmn_nm, kwargs)
        allowed_charset = kwargs.get("reg_exp")
        if not allowed_charset:
            raise ValueError(f"'reg_exp' is required in the DQ_EXPRESSION for column '{clmn_nm}'.")
        allow_null = self._resolve_allow_null(kwargs)

        msg = f"{clmn_nm} must be {min_len}-{max_len} characters matching the allowed set [{allowed_charset}]"
        return self._char_length_charset_result(
            df, clmn_nm, dq_func_nm, min_len, max_len, allowed_charset, allow_null, msg
        )

    # ------------------------------------------------------------------ #
    # 3. char length + numeric-only check
    # ------------------------------------------------------------------ #
    def apply_char_length_numeric_check(self, df: pd.DataFrame, clmn_nm: str, dq_func_nm: str, **kwargs) -> pd.DataFrame:
        """
        Checks that the trimmed value of `clmn_nm` is between char_length[0]
        and char_length[1] characters long AND made up only of digits (0-9).
        Use this for fixed/bounded-width numeric codes (zip codes, padded
        IDs). For "is this a valid number, optionally within a value range"
        use apply_numeric_check instead.

        kwargs:
            char_length: [min, max]   (required)
            allowed_null: "yes"/"no"  (default "yes" -- only these two strings are accepted)
        """
        min_len, max_len = self._get_char_length_bounds(clmn_nm, kwargs)
        allow_null = self._resolve_allow_null(kwargs)

        msg = f"{clmn_nm} must be a {min_len}-{max_len} digit numeric code"
        return self._char_length_charset_result(
            df, clmn_nm, dq_func_nm, min_len, max_len, "0-9", allow_null, msg
        )

    # ------------------------------------------------------------------ #
    # 4. date format check
    # ------------------------------------------------------------------ #
    def apply_date_format_check(self, df: pd.DataFrame, clmn_nm: str, dq_func_nm: str, **kwargs) -> pd.DataFrame:
        """
        Checks that the trimmed value of `clmn_nm` parses cleanly under the
        given strptime-style date_format.

        kwargs:
            date_format: str   (required, e.g. "%Y-%m-%d", "%m/%d/%Y")
            allowed_null: "yes"/"no"  (default "yes" -- only these two strings are accepted)
        """
        date_format = kwargs.get("date_format")
        if not date_format:
            raise ValueError(f"'date_format' is required in the DQ_EXPRESSION for column '{clmn_nm}'.")
        allow_null = self._resolve_allow_null(kwargs)

        values = self._to_str_series(df[clmn_nm])
        blank = values == ""

        def _parses(value):
            try:
                datetime.strptime(value, date_format)
                return True
            except (ValueError, TypeError):
                return False

        format_ok = values.apply(_parses)
        passed = np.where(blank, allow_null, format_ok)
        msg = f"{clmn_nm} does not match expected date format '{date_format}'"
        return self._record_result(df, clmn_nm, dq_func_nm, passed, msg)

    # ------------------------------------------------------------------ #
    # 5. numeric check (value validity + optional range)
    # ------------------------------------------------------------------ #
    def apply_numeric_check(self, df: pd.DataFrame, clmn_nm: str, dq_func_nm: str, **kwargs) -> pd.DataFrame:
        """
        Checks that the trimmed value of `clmn_nm` is a valid number, and
        optionally that it falls within [min_value, max_value].

        kwargs:
            min_value:  number or None  (default None)
            max_value:  number or None  (default None)
            allowed_null: "yes"/"no"  (default "yes" -- only these two strings are accepted)
            numeric:     accepted but ignored -- the original Snowflake class
                         required {"numeric": "yes"} to turn the check on;
                         here numeric validity is always checked, so this key
                         is only kept so existing DQ_EXPRESSION values that
                         still carry it don't need to be edited.
        """
        allow_null = self._resolve_allow_null(kwargs)
        min_value = kwargs.get("min_value")
        max_value = kwargs.get("max_value")

        values = self._to_str_series(df[clmn_nm])
        blank = values == ""
        numeric_vals = pd.to_numeric(values, errors="coerce")
        format_ok = numeric_vals.notna()

        range_ok = pd.Series(True, index=df.index)
        if min_value is not None:
            range_ok &= (numeric_vals >= min_value)
        if max_value is not None:
            range_ok &= (numeric_vals <= max_value)

        passed = np.where(blank, allow_null, format_ok & range_ok)

        bounds = ""
        if min_value is not None or max_value is not None:
            lo = min_value if min_value is not None else "-inf"
            hi = max_value if max_value is not None else "+inf"
            bounds = f" within [{lo}, {hi}]"
        msg = f"{clmn_nm} must be a valid number{bounds}"
        return self._record_result(df, clmn_nm, dq_func_nm, passed, msg)

    # ------------------------------------------------------------------ #
    # 6. decimal check (format + optional precision/scale)
    # ------------------------------------------------------------------ #
    def apply_decimal_check(self, df: pd.DataFrame, clmn_nm: str, dq_func_nm: str, **kwargs) -> pd.DataFrame:
        """
        Checks that the trimmed value of `clmn_nm` is a valid decimal number
        (optional leading '-', digits, optional '.' + digits), and optionally
        that it fits `precision` (total significant digits) and/or `scale`
        (digits after the decimal point) -- the same idea as SQL's
        NUMBER(precision, scale).

        kwargs:
            precision:  int or None  (default None)
            scale:      int or None  (default None)
            allowed_null: "yes"/"no"  (default "yes" -- only these two strings are accepted)
            decimal:     accepted but ignored -- same reasoning as `numeric`
                         on apply_numeric_check: the original class required
                         {"decimal": "yes"} to turn the check on, this version
                         always checks, the key is just tolerated so old
                         DQ_EXPRESSION values keep working unedited.
        """
        allow_null = self._resolve_allow_null(kwargs)
        precision = kwargs.get("precision")
        scale = kwargs.get("scale")
        pattern = re.compile(r"^-?\d+(\.\d+)?$")

        values = self._to_str_series(df[clmn_nm])
        blank = values == ""

        def _valid(value):
            if not pattern.match(value):
                return False
            unsigned = value.lstrip("-")
            int_part, _, dec_part = unsigned.partition(".")
            if precision is not None and (len(int_part) + len(dec_part)) > precision:
                return False
            if scale is not None and len(dec_part) > scale:
                return False
            return True

        format_ok = values.apply(_valid)
        passed = np.where(blank, allow_null, format_ok)

        constraint = ""
        if precision is not None or scale is not None:
            constraint = f" (precision={precision}, scale={scale})"
        msg = f"{clmn_nm} must be a valid decimal number{constraint}"
        return self._record_result(df, clmn_nm, dq_func_nm, passed, msg)

    # ------------------------------------------------------------------ #
    # orchestration
    # ------------------------------------------------------------------ #
    def process_dq_checks(self, df: pd.DataFrame, dataset_name: str, config_rows: list) -> dict:
        """
        Purpose:
            Applies every configured DQ rule to `df` (dispatching to the
            matching apply_*_check method by name, exactly like the original
            class did via getattr), then splits the records into passed and
            failed sets.
        Parameters:
            df: input DataFrame for one dataset/file.
            dataset_name: logical dataset name, used only in the summary.
            config_rows: list of dicts, each with CLMN_NM, DQ_FUNCTION_NM,
                         and DQ_EXPRESSION (a dict of kwargs).
        Returns:
            dict with keys: passed_df, failed_df, summary
        """
        working_df = df.copy()
        original_columns = list(df.columns)
        rule_meta = []  # (clmn_nm, dq_func_nm, result_col)

        for rule in config_rows:
            clmn_nm = rule["CLMN_NM"]
            dq_func_nm = rule["DQ_FUNCTION_NM"]
            expression = rule.get("DQ_EXPRESSION") or {}

            if clmn_nm not in working_df.columns:
                raise ValueError(f"[{dataset_name}] Column '{clmn_nm}' from config not found in the input file.")
            if not hasattr(self, dq_func_nm) or not callable(getattr(self, dq_func_nm)):
                raise ValueError(f"[{dataset_name}] Unknown DQ function '{dq_func_nm}' for column '{clmn_nm}'.")

            check_fn = getattr(self, dq_func_nm)
            working_df = check_fn(working_df, clmn_nm, dq_func_nm, **expression)
            rule_meta.append((clmn_nm, dq_func_nm, f"{clmn_nm}_{dq_func_nm}"))

        result_cols = [rc for _, _, rc in rule_meta]
        working_df["DQ_PASSED"] = working_df[result_cols].all(axis=1) if result_cols else True

        working_df["DQ_FAILED_COLUMNS"] = working_df.apply(
            lambda row: ", ".join(sorted({c for c, _, rc in rule_meta if row[rc] == False})),  # noqa: E712
            axis=1,
        )

        err_cols = sorted({f"ERR_MSG_TX_{c}" for c, _, _ in rule_meta if f"ERR_MSG_TX_{c}" in working_df.columns})
        if err_cols:
            working_df["DQ_ERROR_DETAILS"] = working_df[err_cols].apply(
                lambda row: "; ".join(v for v in row if v), axis=1
            )
        else:
            working_df["DQ_ERROR_DETAILS"] = ""

        passed_df = working_df.loc[working_df["DQ_PASSED"], original_columns].reset_index(drop=True)
        failed_df = working_df.loc[
            ~working_df["DQ_PASSED"], original_columns + ["DQ_FAILED_COLUMNS", "DQ_ERROR_DETAILS"]
        ].reset_index(drop=True)

        check_breakdown = {
            f"{clmn}::{fn}": {
                "passed": int(working_df[rc].sum()),
                "failed": int((~working_df[rc]).sum()),
            }
            for clmn, fn, rc in rule_meta
        }

        summary = {
            "dataset": dataset_name,
            "total_rows": int(len(working_df)),
            "passed_rows": int(len(passed_df)),
            "failed_rows": int(len(failed_df)),
            "checks_applied": len(rule_meta),
            "check_breakdown": check_breakdown,
        }
        return {"passed_df": passed_df, "failed_df": failed_df, "summary": summary}

    def dq_load(self, df: pd.DataFrame, dataset_name: str, config_rows: list) -> dict:
        """
        Purpose:
            End-to-end DQ entry point for one dataset -- mirrors the original
            class's DataQuality_Load. If no active rules exist for this
            dataset, every row passes through untouched (same "no config ->
            no checks" behavior the original had).
        Parameters:
            df: input DataFrame for one dataset/file.
            dataset_name: logical dataset name (matched against the config).
            config_rows: list of rule dicts already filtered to this dataset.
        Returns:
            dict with keys: passed_df, failed_df, summary
        """
        if not config_rows:
            summary = {
                "dataset": dataset_name,
                "total_rows": int(len(df)),
                "passed_rows": int(len(df)),
                "failed_rows": 0,
                "checks_applied": 0,
                "check_breakdown": {},
                "note": f"No active DQ rules found for dataset '{dataset_name}'; all rows passed through.",
            }
            return {"passed_df": df.copy(), "failed_df": df.iloc[0:0].copy(), "summary": summary}

        return self.process_dq_checks(df, dataset_name, config_rows)
