"""
test_dq_framework.py
=====================
Unit tests for the seven DQ check functions and for the config-driven
orchestration (process_dq_checks / dq_load). Run with:

    pytest tests/ -v
"""
import json

import pandas as pd
import pytest

from src.dq_framework import DataQuality


@pytest.fixture
def dq():
    return DataQuality()


# ---------------------------------------------------------------------- #
# 1. apply_char_length_check
# ---------------------------------------------------------------------- #
def test_char_length_check_pass_and_fail(dq):
    df = pd.DataFrame({"name": ["Sheryl", "Al", "A" * 25]})
    out = dq.apply_char_length_check(df, "name", "apply_char_length_check", char_length=[3, 20])
    assert out["name_apply_char_length_check"].tolist() == [True, False, False]


def test_char_length_check_blank_passes_by_default(dq):
    df = pd.DataFrame({"name": ["", None]})
    out = dq.apply_char_length_check(df, "name", "apply_char_length_check", char_length=[3, 20])
    assert out["name_apply_char_length_check"].tolist() == [True, True]


def test_char_length_check_allowed_null_no_makes_blank_fail(dq):
    df = pd.DataFrame({"name": ["", None]})
    out = dq.apply_char_length_check(df, "name", "apply_char_length_check", char_length=[3, 20], allowed_null="no")
    assert out["name_apply_char_length_check"].tolist() == [False, False]


def test_char_length_check_missing_config_raises(dq):
    df = pd.DataFrame({"name": ["Sheryl"]})
    with pytest.raises(ValueError):
        dq.apply_char_length_check(df, "name", "apply_char_length_check")  # no char_length kwarg


# ---------------------------------------------------------------------- #
# 2. apply_char_length_alphanumeric_check
# ---------------------------------------------------------------------- #
def test_char_length_alphanumeric_check(dq):
    df = pd.DataFrame({"cust_id": ["DD37Cf93aecA6Dc", "bad id!!", "short"]})
    out = dq.apply_char_length_alphanumeric_check(
        df, "cust_id", "apply_char_length_alphanumeric_check", char_length=[15, 15]
    )
    assert out["cust_id_apply_char_length_alphanumeric_check"].tolist() == [True, False, False]
    assert "cust_id" in out.loc[1, "ERR_MSG_TX_cust_id"]


def test_char_length_alphanumeric_custom_charset(dq):
    df = pd.DataFrame({"code": ["ABC-123", "ABC 123"]})
    out = dq.apply_char_length_alphanumeric_check(
        df, "code", "apply_char_length_alphanumeric_check", char_length=[7, 7], reg_exp="A-Za-z0-9-"
    )
    # hyphen allowed via custom reg_exp, space is not
    assert out["code_apply_char_length_alphanumeric_check"].tolist() == [True, False]


# ---------------------------------------------------------------------- #
# 2b. apply_reg_exp_check
# ---------------------------------------------------------------------- #
# The exact two reg_exp variants supplied for this check (7 config rows used
# only these two strings, varying char_length). Both use the same character
# family: alphanumeric, space, comma, #, @, underscore, slash, =, +, >, ".",
# parens, &, quote, hyphen. Variant A additionally has a "\\_" in the JSON
# source, which after json.loads becomes a literal backslash + underscore in
# the string -- regex reads that as a (redundant) escaped underscore, NOT as
# "allow a literal backslash character". That's a property of what got
# pasted in, not a bug in the check -- see the docstring note on this.
REG_EXP_VARIANT_A = r"a-zA-Z0-9, #@\_//=+>.()&''-"   # as parsed from {"reg_exp": "...\\_..."}
REG_EXP_VARIANT_B = r"a-zA-Z0-9, #@_//=+>.()&'-"      # as parsed from {"reg_exp": "..._..."}  (no backslash)


@pytest.mark.parametrize("reg_exp", [REG_EXP_VARIANT_A, REG_EXP_VARIANT_B])
def test_reg_exp_check_allows_every_character_in_the_set(dq, reg_exp):
    df = pd.DataFrame({"val": [
        "Hello, World",   # comma + space
        "test#tag@co",    # # and @
        "a_b",            # underscore
        "path//to",       # double slash
        "x=y+z",          # = +
        "a>b",            # >
        "3.14",           # .
        "(paren)",        # parens
        "AT&T",           # &
        "it's",           # apostrophe
        "dash-here",      # hyphen
    ]})
    out = dq.apply_reg_exp_check(df, "val", "apply_reg_exp_check", char_length=[1, 30], reg_exp=reg_exp)
    assert out["val_apply_reg_exp_check"].all(), out.loc[~out["val_apply_reg_exp_check"], ["val", "ERR_MSG_TX_val"]]


def test_reg_exp_check_rejects_characters_outside_the_set(dq):
    df = pd.DataFrame({"val": ["semi;colon", "dollar$sign"]})
    out = dq.apply_reg_exp_check(df, "val", "apply_reg_exp_check", char_length=[1, 30], reg_exp=REG_EXP_VARIANT_B)
    assert not out["val_apply_reg_exp_check"].any()


def test_reg_exp_check_enforces_char_length_too(dq):
    # variant B, char_length [2,3] -- one of the exact rows supplied
    df = pd.DataFrame({"code": ["AB", "ABC", "A", "ABCD"]})
    out = dq.apply_reg_exp_check(df, "code", "apply_reg_exp_check", char_length=[2, 3], reg_exp=REG_EXP_VARIANT_B)
    assert out["code_apply_reg_exp_check"].tolist() == [True, True, False, False]


def test_reg_exp_check_requires_reg_exp_kwarg(dq):
    df = pd.DataFrame({"val": ["anything"]})
    with pytest.raises(ValueError):
        dq.apply_reg_exp_check(df, "val", "apply_reg_exp_check", char_length=[1, 10])  # no reg_exp


def test_reg_exp_check_blank_respects_allowed_null(dq):
    df = pd.DataFrame({"val": ["", None]})
    out = dq.apply_reg_exp_check(df, "val", "apply_reg_exp_check", char_length=[1, 10], reg_exp="A-Za-z0-9")
    assert out["val_apply_reg_exp_check"].tolist() == [True, True]  # allowed_null defaults to "yes"

    out2 = dq.apply_reg_exp_check(
        df, "val", "apply_reg_exp_check", char_length=[1, 10], reg_exp="A-Za-z0-9", allowed_null="no"
    )
    assert out2["val_apply_reg_exp_check"].tolist() == [False, False]


def test_reg_exp_check_invalid_character_class_raises_clear_error(dq):
    # a lone trailing backslash escapes the template's closing ']', leaving
    # the character class unterminated -- a genuinely malformed config value
    df = pd.DataFrame({"val": ["x"]})
    with pytest.raises(ValueError):
        dq.apply_reg_exp_check(df, "val", "apply_reg_exp_check", char_length=[1, 10], reg_exp="\\")


def test_char_length_alphanumeric_and_reg_exp_check_share_engine_but_differ_in_default(dq):
    # apply_char_length_alphanumeric_check defaults reg_exp to A-Za-z0-9;
    # apply_reg_exp_check has no default -- it must be supplied explicitly.
    df = pd.DataFrame({"val": ["AB12"]})
    out = dq.apply_char_length_alphanumeric_check(df.copy(), "val", "apply_char_length_alphanumeric_check", char_length=[1, 10])
    assert out["val_apply_char_length_alphanumeric_check"].iloc[0]

    with pytest.raises(ValueError):
        dq.apply_reg_exp_check(df.copy(), "val", "apply_reg_exp_check", char_length=[1, 10])


# ---------------------------------------------------------------------- #
# 3. apply_char_length_numeric_check
# ---------------------------------------------------------------------- #
def test_char_length_numeric_check(dq):
    df = pd.DataFrame({"idx": ["1", "99", "100", "abc", "1000"]})
    out = dq.apply_char_length_numeric_check(df, "idx", "apply_char_length_numeric_check", char_length=[1, 3])
    assert out["idx_apply_char_length_numeric_check"].tolist() == [True, True, True, False, False]


# ---------------------------------------------------------------------- #
# 4. apply_date_format_check
# ---------------------------------------------------------------------- #
def test_date_format_check(dq):
    df = pd.DataFrame({"dt": ["2020-08-24", "2020-13-40", "08/24/2020", None]})
    out = dq.apply_date_format_check(df, "dt", "apply_date_format_check", date_format="%Y-%m-%d")
    assert out["dt_apply_date_format_check"].tolist() == [True, False, False, True]  # None -> blank -> allowed


def test_date_format_check_requires_date_format_kwarg(dq):
    df = pd.DataFrame({"dt": ["2020-08-24"]})
    with pytest.raises(ValueError):
        dq.apply_date_format_check(df, "dt", "apply_date_format_check")


# ---------------------------------------------------------------------- #
# 5. apply_numeric_check
# ---------------------------------------------------------------------- #
def test_numeric_check_with_range(dq):
    df = pd.DataFrame({"price": ["19.99", "-5", "abc", "150", None]})
    out = dq.apply_numeric_check(df, "price", "apply_numeric_check", min_value=0, max_value=100)
    assert out["price_apply_numeric_check"].tolist() == [True, False, False, False, True]


def test_numeric_check_no_range_just_validity(dq):
    df = pd.DataFrame({"qty": ["10", "abc", "-3.5"]})
    out = dq.apply_numeric_check(df, "qty", "apply_numeric_check")
    assert out["qty_apply_numeric_check"].tolist() == [True, False, True]


# ---------------------------------------------------------------------- #
# 6. apply_decimal_check
# ---------------------------------------------------------------------- #
def test_decimal_check_scale(dq):
    df = pd.DataFrame({"amt": ["24.99", "24.999", "100", "abc", "-5.5"]})
    out = dq.apply_decimal_check(df, "amt", "apply_decimal_check", scale=2)
    assert out["amt_apply_decimal_check"].tolist() == [True, False, True, False, True]


def test_decimal_check_precision_and_scale(dq):
    df = pd.DataFrame({"amt": ["1234.56", "12345.67", "1.5", "0.999"]})
    out = dq.apply_decimal_check(df, "amt", "apply_decimal_check", precision=6, scale=2)
    assert out["amt_apply_decimal_check"].tolist() == [True, False, True, False]


def test_decimal_check_handles_none_without_crashing(dq):
    # regression test: pandas' default string dtype used to leave a stray
    # float NaN in the "stringified" column, which crashed the regex match.
    df = pd.DataFrame({"amt": ["10.50", None]})
    out = dq.apply_decimal_check(df, "amt", "apply_decimal_check", scale=2)
    assert out["amt_apply_decimal_check"].tolist() == [True, True]

# ---------------------------------------------------------------------- #
# allowed_null resolver
# ---------------------------------------------------------------------- #
@pytest.mark.parametrize("kwargs,expected", [
    ({}, True),                                # nothing set -> default "yes"
    ({"allowed_null": "yes"}, True),
    ({"allowed_null": "no"}, False),
    ({"allowed_null": "Yes"}, True),           # case-insensitive
    ({"allowed_null": "NO"}, False),
    ({"allowed_null": "  yes  "}, True),       # surrounding whitespace tolerated
])
def test_resolve_allow_null(dq, kwargs, expected):
    assert dq._resolve_allow_null(kwargs) is expected


@pytest.mark.parametrize("bad_value", ["y", "n", "true", "false", "1", "0", True, False, "maybe"])
def test_resolve_allow_null_rejects_anything_other_than_yes_or_no(dq, bad_value):
    # only the literal strings "yes"/"no" are accepted now -- no synonyms,
    # no booleans. A typo or an old-style value should be caught loudly
    # rather than silently guessed at.
    with pytest.raises(ValueError):
        dq._resolve_allow_null({"allowed_null": bad_value})


def test_allow_null_key_is_no_longer_recognized(dq):
    # "allow_null" (the old boolean-key convention) was removed on purpose --
    # only "allowed_null" is read now. Passing the old key is not an error
    # (every function still takes **kwargs), it's just silently unused, so
    # the result falls back to the default (True) rather than raising.
    assert dq._resolve_allow_null({"allow_null": False}) is True
    assert dq._resolve_allow_null({"allow_null": "no"}) is True


def test_allowed_null_no_makes_blank_fail_on_reg_exp_check(dq):
    # this is the exact shape of the user's real config row 1:
    # {"allowed_null": "no", "char_length": [3, 5], "reg_exp": "a-zA-Z0-9"}
    df = pd.DataFrame({"code": ["AB", "", None, "ABC"]})
    out = dq.apply_reg_exp_check(
        df, "code", "apply_reg_exp_check", allowed_null="no", char_length=[3, 5], reg_exp="a-zA-Z0-9"
    )
    # "AB" fails length (2 < 3), blanks now correctly fail since allowed_null=no, "ABC" passes
    assert out["code_apply_reg_exp_check"].tolist() == [False, False, False, True]


def test_allowed_null_yes_lets_blank_pass_on_numeric_check(dq):
    df = pd.DataFrame({"amt": ["10", "", None]})
    out = dq.apply_numeric_check(df, "amt", "apply_numeric_check", numeric="yes", allowed_null="yes")
    assert out["amt_apply_numeric_check"].tolist() == [True, True, True]


# ---------------------------------------------------------------------- #
# legacy numeric="yes" / decimal="yes" flags (tolerated, no effect)
# ---------------------------------------------------------------------- #
def test_numeric_check_with_legacy_numeric_yes_flag(dq):
    # the original class required {"numeric": "yes"} to turn the check on;
    # this version always checks, so the flag should just be a harmless no-op
    df = pd.DataFrame({"amt": ["10", "abc", "-3.5"]})
    with_flag = dq.apply_numeric_check(df.copy(), "amt", "apply_numeric_check", numeric="yes")
    without_flag = dq.apply_numeric_check(df.copy(), "amt", "apply_numeric_check")
    assert with_flag["amt_apply_numeric_check"].tolist() == without_flag["amt_apply_numeric_check"].tolist()
    assert with_flag["amt_apply_numeric_check"].tolist() == [True, False, True]


def test_decimal_check_with_legacy_decimal_yes_flag(dq):
    df = pd.DataFrame({"amt": ["10.50", "abc"]})
    out = dq.apply_decimal_check(df, "amt", "apply_decimal_check", decimal="yes", scale=2)
    assert out["amt_apply_decimal_check"].tolist() == [True, False]


# ---------------------------------------------------------------------- #
# reg_exp charset variants from the real config (letters-only, alnum-only)
# ---------------------------------------------------------------------- #
def test_reg_exp_check_letters_only_charset(dq):
    # {"char_length": [3, 3], "reg_exp": "a-zA-Z"} -- e.g. a 3-letter code
    df = pd.DataFrame({"code": ["USD", "US1", "US"]})
    out = dq.apply_reg_exp_check(df, "code", "apply_reg_exp_check", char_length=[3, 3], reg_exp="a-zA-Z")
    assert out["code_apply_reg_exp_check"].tolist() == [True, False, False]  # digit and short both fail


@pytest.mark.parametrize("length_bounds", [[3, 5], [4, 4], [2, 2]])
def test_reg_exp_check_plain_alphanumeric_charset(dq, length_bounds):
    # {"char_length": [...], "reg_exp": "a-zA-Z0-9"} -- several real rows use exactly this
    min_len, max_len = length_bounds
    good_value = "A1" * ((max_len // 2) + 1)
    good_value = good_value[:max_len]
    df = pd.DataFrame({"val": [good_value, "!!bad!!"]})
    out = dq.apply_reg_exp_check(df, "val", "apply_reg_exp_check", char_length=length_bounds, reg_exp="a-zA-Z0-9")
    assert out["val_apply_reg_exp_check"].tolist() == [True, False]


# ---------------------------------------------------------------------- #
# literal reproduction of the user's raw config rows, parsed exactly as
# config_loader.get_rules_for_dataset would parse them
# ---------------------------------------------------------------------- #
# ---------------------------------------------------------------------- #
# every distinct kwarg combination from the user-supplied config rows --
# expressed as the dicts json.loads would produce, which sidesteps Python's
# own raw-string/quote-escaping gotchas rather than the framework's
# ---------------------------------------------------------------------- #
def test_all_supplied_expressions_run_without_error(dq):
    rule_kwargs = [
        ("apply_reg_exp_check", {"allowed_null": "no", "char_length": [3, 5], "reg_exp": "a-zA-Z0-9"}),
        ("apply_reg_exp_check", {"char_length": [1, 50], "reg_exp": "a-zA-Z0-9, #@_//=+>.()&'-"}),
        ("apply_numeric_check", {"numeric": "yes"}),
        ("apply_reg_exp_check", {"char_length": [3, 3], "reg_exp": "a-zA-Z"}),
        ("apply_reg_exp_check", {"char_length": [4, 4], "reg_exp": "a-zA-Z0-9"}),
        ("apply_reg_exp_check", {"char_length": [2, 2], "reg_exp": "a-zA-Z0-9"}),
        ("apply_reg_exp_check", {"char_length": [1, 30], "reg_exp": "a-zA-Z0-9, #@\\_//=+>.()&''-"}),
        ("apply_reg_exp_check", {"allowed_null": "yes", "char_length": [1, 3], "reg_exp": "a-zA-Z0-9, #@\\_//=+>.()&''-"}),
        ("apply_numeric_check", {"numeric": "yes", "allowed_null": "yes"}),
        ("apply_reg_exp_check", {"char_length": [2, 3], "reg_exp": "a-zA-Z0-9, #@_//=+>.()&'-"}),
    ]
    df = pd.DataFrame({"col": ["Ab1", "test value", None, ""]})
    for dq_func_nm, expression in rule_kwargs:
        result_df = getattr(dq, dq_func_nm)(df.copy(), "col", dq_func_nm, **expression)
        assert f"col_{dq_func_nm}" in result_df.columns
        assert result_df[f"col_{dq_func_nm}"].dtype == bool


def test_raw_json_text_from_user_parses_to_the_same_dict(dq):
    # confirms the *exact* raw text the user pasted (with its \\ and '' as
    # literally typed) round-trips through json.loads to what the test above
    # exercises -- built via json.dumps so this test itself has no
    # hand-escaped quote literals to get wrong.
    expected = {"char_length": [1, 30], "reg_exp": "a-zA-Z0-9, #@\\_//=+>.()&''-"}
    raw_text_from_user = '{  "char_length": [ 1, 30 ], "reg_exp": "a-zA-Z0-9, #@\\\\_//=+>.()&\'\'-"}'
    assert json.loads(raw_text_from_user) == expected


# ---------------------------------------------------------------------- #
# orchestration: process_dq_checks / dq_load
# ---------------------------------------------------------------------- #
def test_process_dq_checks_splits_passed_and_failed(dq):
    df = pd.DataFrame({
        "id": ["ABC123", "!!!!!!"],
        "amount": ["10.00", "not_a_number"],
    })
    config_rows = [
        {"CLMN_NM": "id", "DQ_FUNCTION_NM": "apply_char_length_alphanumeric_check",
         "DQ_EXPRESSION": {"char_length": [6, 6]}},
        {"CLMN_NM": "amount", "DQ_FUNCTION_NM": "apply_decimal_check",
         "DQ_EXPRESSION": {"scale": 2}},
    ]
    result = dq.process_dq_checks(df, "TEST_DATASET", config_rows)

    assert result["summary"]["total_rows"] == 2
    assert result["summary"]["passed_rows"] == 1
    assert result["summary"]["failed_rows"] == 1
    assert list(result["passed_df"]["id"]) == ["ABC123"]
    assert list(result["failed_df"]["id"]) == ["!!!!!!"]
    # passed_df keeps only original columns -- no DQ bookkeeping columns leak into clean output
    assert "DQ_FAILED_COLUMNS" not in result["passed_df"].columns
    assert "id" in result["failed_df"].loc[0, "DQ_FAILED_COLUMNS"]
    assert "amount" in result["failed_df"].loc[0, "DQ_FAILED_COLUMNS"]


def test_dq_load_with_no_config_passes_everything_through(dq):
    df = pd.DataFrame({"col": ["a", "b", "c"]})
    result = dq.dq_load(df, "UNCONFIGURED_DATASET", config_rows=[])
    assert result["summary"]["passed_rows"] == 3
    assert result["summary"]["failed_rows"] == 0
    assert "note" in result["summary"]


def test_process_dq_checks_unknown_function_raises(dq):
    df = pd.DataFrame({"col": ["a"]})
    config_rows = [{"CLMN_NM": "col", "DQ_FUNCTION_NM": "apply_totally_made_up_check", "DQ_EXPRESSION": {}}]
    with pytest.raises(ValueError):
        dq.process_dq_checks(df, "TEST_DATASET", config_rows)


def test_process_dq_checks_unknown_column_raises(dq):
    df = pd.DataFrame({"col": ["a"]})
    config_rows = [{"CLMN_NM": "does_not_exist", "DQ_FUNCTION_NM": "apply_char_length_check",
                     "DQ_EXPRESSION": {"char_length": [1, 5]}}]
    with pytest.raises(ValueError):
        dq.process_dq_checks(df, "TEST_DATASET", config_rows)


def test_multiple_rules_on_same_column_accumulate_errors(dq):
    df = pd.DataFrame({"idx": ["9999"]})  # fails both length and range
    config_rows = [
        {"CLMN_NM": "idx", "DQ_FUNCTION_NM": "apply_char_length_numeric_check",
         "DQ_EXPRESSION": {"char_length": [1, 3]}},
        {"CLMN_NM": "idx", "DQ_FUNCTION_NM": "apply_numeric_check",
         "DQ_EXPRESSION": {"max_value": 100}},
    ]
    result = dq.process_dq_checks(df, "TEST_DATASET", config_rows)
    details = result["failed_df"].loc[0, "DQ_ERROR_DETAILS"]
    assert "digit numeric code" in details
    assert "valid number" in details
