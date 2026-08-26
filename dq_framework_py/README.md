# Data Quality Framework

A lightweight, config-driven Data Quality (DQ) framework in Python. Point it
at any delimited file, declare which columns to check and how in one config
file, and it splits every run into a **passed** folder and a **dq_error**
folder.

## What changed from the original `DataQuality` class

The original class was built for Snowflake: it took a `snowpark.Session`,
read/wrote Snowflake tables, and logged to Snowflake audit/error tables via
stored procedures. That works when both the input and the output live in
Snowflake. It doesn't apply here, where the input is a flat file and the
output is local "passed" / "dq_error" folders.

So this version keeps the **exact method names the original class's own
docstring promised** -- the six `apply_*_check` functions, `process_dq_checks`,
and `dq_load` -- and reimplements all of them on pandas so they actually run
end to end against a file. A seventh check, `apply_reg_exp_check`, was added
afterward (it also existed in the original class) for columns whose allowed
character set is something other than plain alphanumeric. Everything
Snowflake-specific (the session,
`SP_AUDIT_LOG`/`SP_HANDLE_EXCEPTION` calls, `PRCS_LG_TBL`, sequences, schema
casting against a target table) has been dropped rather than faked, since
none of it is reachable without a warehouse. If a future version of this
project needs to land into Snowflake instead of local folders, only
`src/pipeline.py`'s output step should need to change -- `src/dq_framework.py`
doesn't know or care where its input came from or where its output goes.

## Project structure

```
dq_framework/
├── config/
│   └── dq_rules_config.csv     # <- declare checks here (dataset, column, function, expression)
├── data/
│   ├── input/                  # source files land here
│   │   ├── customers-100.csv
│   │   └── products-10.csv     # small demo file: 2nd file type + decimal check
│   ├── passed/                 # rows that passed every check, written here per run
│   └── dq_error/                # rows that failed >=1 check, written here per run
├── src/
│   ├── dq_framework.py         # the DataQuality class -- the 7 checks + orchestration
│   ├── config_loader.py        # reads/filters config/dq_rules_config.csv
│   └── pipeline.py             # read file -> run checks -> write passed/dq_error/log
├── tests/
│   ├── test_dq_framework.py    # unit tests for each of the 7 checks
│   └── test_pipeline.py        # config loading + full pipeline / folder-routing tests
├── logs/                       # one JSON run-summary per run
├── main.py                     # CLI entry point
├── conftest.py                 # lets `from src...` imports resolve for pytest
└── requirements.txt
```

## Quick start

```bash
pip install -r requirements.txt

# run the real uploaded file
python main.py --input data/input/customers-100.csv

# run the demo second file type
python main.py --input data/input/products-10.csv

# run the tests
pytest tests/ -v
```

Each run prints a JSON summary and writes the same summary to `logs/`:

```json
{
  "dataset": "CUSTOMERS",
  "total_rows": 100,
  "passed_rows": 100,
  "failed_rows": 0,
  "checks_applied": 6,
  "check_breakdown": { "...": {"passed": 100, "failed": 0} },
  "passed_file": "data/passed/CUSTOMERS_20260824_205848.csv",
  "error_file": "data/dq_error/CUSTOMERS_20260824_205848.csv"
}
```

`main.py` exits with status `1` if any row failed a check (so a scheduler or
CI job can catch it), `0` otherwise.

## The config file -- this is how it supports every file, not just customers

`config/dq_rules_config.csv` has one row per check:

| Column | Meaning |
|---|---|
| `DATASET_NM` | Logical dataset name, e.g. `CUSTOMERS`. Ties config rows to an input file -- see dataset-name matching below. |
| `CLMN_NM` | The column this rule checks. |
| `DQ_FUNCTION_NM` | Name of a method on `DataQuality` to run, e.g. `apply_numeric_check`. Must match a real method name -- the framework calls it dynamically (`getattr(self, DQ_FUNCTION_NM)`), the same dispatch pattern the original class used. |
| `DQ_EXPRESSION` | JSON object of keyword arguments for that function, e.g. `{"char_length": [15, 15]}`. |
| `IS_ACTIVE` | `Y`/`N`. Flip to `N` to disable a rule without deleting it. |

**To support a new file type, you don't touch any code** -- add rows with a
new `DATASET_NM` and drop the file in `data/input/`. That's the whole
extension point.

### How a filename maps to `DATASET_NM`

`customers-100.csv` -> strip the trailing `-100` and extension -> `CUSTOMERS`.
This matches the common "extract with a batch/row-count suffix" naming
pattern (`orders_20260101.csv` -> `ORDERS` works the same way). If a filename
doesn't follow that pattern, pass it explicitly:

```bash
python main.py --input data/input/widget_extract_final.csv --dataset WIDGETS
```

## The `allowed_null` config key

Every check accepts one key for this: `"allowed_null": "yes"` / `"no"`
(also accepts `"y"`/`"n"`, `"true"`/`"false"`, `"1"`/`"0"`, or an actual
bool). Default is `"yes"` -- a blank/null value automatically passes that
check ("is this well-formed *if present*"). Set `"allowed_null": "no"` in
the expression to also make the column mandatory.

There used to be a second, separate key (`allow_null`, a plain boolean) --
it's been removed on purpose so there's only one way to write this in a
config row. Passing the old `allow_null` key doesn't raise an error (every
check still takes `**kwargs`), it's just silently unused and falls back to
the default (`"yes"`) -- so **any existing rule still using `allow_null`
needs to be rewritten to `allowed_null` or it will silently stop enforcing
the mandatory check it was meant to enforce.** `apply_numeric_check` and
`apply_decimal_check` also still accept (and ignore) the unrelated legacy
`"numeric": "yes"` / `"decimal": "yes"` flags from the original
Snowflake-style config -- those functions always validate now, so the flag
isn't needed, but rules that still carry it don't need to be edited.

## The seven check functions

Every check shares the same contract: it adds a boolean
`{column}_{function_name}` column (`True` = passed) and, on failure, appends
a message to a rolling `ERR_MSG_TX_{column}` column. All seven accept
`allowed_null` as described above.

| Function | Required kwargs | Optional kwargs | Use for |
|---|---|---|---|
| `apply_char_length_check` | `char_length: [min, max]` | `allowed_null` | Free text length bounds (names, cities) |
| `apply_char_length_alphanumeric_check` | `char_length: [min, max]` | `reg_exp` (custom charset, default `A-Za-z0-9`), `allowed_null` | Fixed-format alphanumeric IDs |
| `apply_reg_exp_check` | `char_length: [min, max]`, `reg_exp` (charset, no default -- must be supplied) | `allowed_null` | Free text that needs to allow specific punctuation (company names, addresses) |
| `apply_char_length_numeric_check` | `char_length: [min, max]` | `allowed_null` | Fixed/bounded-width digit-only codes (zip codes, padded IDs) |
| `apply_date_format_check` | `date_format` (strptime pattern, e.g. `"%Y-%m-%d"`) | `allowed_null` | Date/timestamp columns |
| `apply_numeric_check` | -- | `min_value`, `max_value`, `allowed_null` | "Is this a valid number", optionally range-bound |
| `apply_decimal_check` | -- | `precision` (total digits), `scale` (digits after the decimal point), `allowed_null` | Decimal amounts, same idea as SQL `NUMBER(precision, scale)` |


`apply_char_length_numeric_check` vs `apply_numeric_check`: the former checks
*format* (an N-to-M digit string, e.g. a 5-digit zip code where `"00501"`
must stay 5 characters); the latter checks *value* (is it a real number,
optionally in a range). Use either or both on the same column, as the
`PRODUCTS` example does for `Price`.

`apply_char_length_alphanumeric_check` vs `apply_reg_exp_check`: same engine
underneath (length bound + a character class), the only difference is the
default. The alphanumeric check defaults `reg_exp` to `A-Za-z0-9` if you
don't pass one; `apply_reg_exp_check` has no default and raises if `reg_exp`
is missing -- use it whenever the allowed set is genuinely custom (the
`CUSTOMERS.Company` rule in the config is a real example: company names
legitimately contain commas, periods, `&`, apostrophes, and hyphens).

**A note on `reg_exp` and backslashes.** The value is spliced directly into
a regex character class (`[...]`), so normal character-class rules apply: a
literal `-` should sit first or last, and if you genuinely need to allow a
literal backslash character in the data, write `"\\\\"` in the JSON (which
survives `json.loads` as a single `\`, which regex then reads as an escaped
backslash). A single `"\\_"` parses as just a redundantly-escaped `_` -- it
does **not** also allow a literal backslash character. If your `reg_exp`
produces a malformed character class (e.g. a lone trailing backslash), the
check raises a `ValueError` naming the column and the bad pattern rather
than failing every row silently.

## What's in `data/input/` and why

- **`customers-100.csv`** -- the file you uploaded. It's clean (no nulls, no
  duplicate IDs, every date matches `YYYY-MM-DD`), so with the configured
  rules all 100 rows pass and `dq_error` comes back empty. That's a correct
  result, not a skipped test -- see `tests/` for cases that exercise the
  failure path directly.
- **`products-10.csv`** -- a small file I created to prove two things
  concretely: (1) the framework works against a second, differently-shaped
  file with zero code changes, just new config rows, and (2) `dq_error`
  actually catches bad records. 4 of its 10 rows are intentionally invalid
  (a mis-scaled price, a blank required name, a too-short ID, a negative
  price) and land in `dq_error` with the specific reason for each.

## Extending the framework

**Add a check function:** add a method to `DataQuality` following the same
contract (see any existing `apply_*_check` for the pattern), then reference
its name in `DQ_FUNCTION_NM` in the config. No other code changes needed --
`process_dq_checks` dispatches by name.

**Add a file type:** add config rows with a new `DATASET_NM`, drop the file
in `data/input/`, run `main.py --input <path>`.

## Known limits (kept out on purpose, to keep this simple)

- No primary-key-based error trace-back to the source system -- `dq_error`
  rows carry the full original row plus the failure reason, which is enough
  to act on directly but isn't a normalized, joinable error log.
- `DQ_FAILED_COLUMNS` / `DQ_ERROR_DETAILS` are built row-by-row
  (`DataFrame.apply`), which is simple to read but not the fastest option at
  very large (multi-million-row) volumes -- vectorizing that step or
  chunking the file would be the next thing to optimize if this needs to
  scale up.
- No type-casting step against a target schema (the original had one via
  `cast_columns_to_table_schema`). This framework validates the raw text
  values; casting to final types is a natural next stage after `passed/`.
