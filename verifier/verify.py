import argparse
import ast
import json
import os
import re
import sys
from contextlib import redirect_stdout, redirect_stderr

from collections import Counter
from datetime import date, datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP

import pandas as pd

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    TimestampType,
    DateType,
    ArrayType,
    MapType,
    StructType,
    DecimalType,
    BinaryType,
)


# ============================================================
# REQUIRED COLUMNS
# ============================================================

DECISION_REQUIRED = [
    "transaction_id",
    "r1_triggered",
    "r2_triggered",
    "r3_triggered",
    "r4_triggered",
    "r5_block_triggered",
    "decision",
]

ALERT_REQUIRED = [
    "rule_id",
    "source_account",
    "trigger_transaction_id",
    "window_start",
    "window_end",
    "destination_account",
    "observed_count",
    "observed_amount_inr",
    "supporting_transaction_ids",
    "explanation",
]

DECISION_KEYS = ["transaction_id"]

ALERT_KEYS = [
    "rule_id",
    "source_account",
    "trigger_transaction_id",
    "window_start",
    "window_end",
]


# ============================================================
# NORMALIZATION
# ============================================================

def is_null(value):
    """Safely detect scalar null values, including Pandas/NumPy NaN."""
    if value is None:
        return True

    if isinstance(value, (list, tuple, dict)):
        return False

    try:
        result = pd.isna(value)
        # pd.isna can return numpy.bool_, so convert scalar results safely.
        if not hasattr(result, "__len__"):
            return bool(result)
    except (TypeError, ValueError):
        pass

    return False


def normalize_timestamp(value):
    """Normalize timestamps to UTC ISO format."""

    if is_null(value):
        return None

    try:
        timestamp = pd.to_datetime(value, utc=True)

        return timestamp.strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    except (ValueError, TypeError, OverflowError):
        return str(value).strip()


def normalize_alert_id(value):
    """Treat the optional '-ALL-' placeholder as an ID-format difference."""
    if is_null(value):
        return None
    return re.sub(r"-ALL(?=-\d{8,14}$)", "", str(value).strip())


def normalize_array(value, column=None):
    """Normalize arrays represented as lists or strings."""
    if is_null(value):
        return None

    if isinstance(value, (list, tuple)):
        parsed = value
    else:
        text = str(value).strip()
        if not text:
            return None
        try:
            parsed = json.loads(text)
        except (ValueError, TypeError):
            try:
                parsed = ast.literal_eval(text)
            except (ValueError, SyntaxError):
                return text

    if isinstance(parsed, (list, tuple)):
        if column == "related_alert_ids":
            normalized_items = [normalize_alert_id(item) for item in parsed]
        else:
            normalized_items = [normalize(item) for item in parsed]
        return json.dumps(normalized_items, sort_keys=True)

    return normalize(parsed)


def normalize_decimal(value, places=None):
    """Normalize numeric values without floating-point noise.

    Empty/blank values become None so they act as wildcards when they appear
    in the expected data. If `places` is given, the number is rounded
    (half-up) to that many decimal places and always formatted with exactly
    that many decimals (e.g. 60000 and 60000.00 both become "60000.00").
    """
    if is_null(value):
        return None

    text = str(value).strip()
    if not text:
        return None

    try:
        number = Decimal(text)
        if not number.is_finite():
            return str(number)
        if places is not None:
            number = number.quantize(
                Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP
            )
            return format(number, "f")
        number = number.quantize(Decimal("0.000001"))
        return format(number.normalize(), "f")
    except (InvalidOperation, ValueError, TypeError):
        return text


def normalize_boolean(value):
    """Normalize boolean representations."""
    if is_null(value):
        return None
    if isinstance(value, bool):
        return value

    text = str(value).strip().lower()
    if text in ("true", "1", "yes"):
        return True
    if text in ("false", "0", "no"):
        return False
    return text


# These are deterministic numeric business fields. Do not apply numeric
# conversion to account numbers, transaction IDs, or other identifier fields.
NUMERIC_COLUMNS = {
    "amount",
    "observed_count",
    "observed_amount_inr",
    "r5_risk_score",
}

# Numeric columns that are rounded to two decimal places before comparing,
# so 60000, 60000.0 and 60000.00 are all treated as equal.
TWO_DECIMAL_COLUMNS = {
    "amount_threshold_inr",
}

# Columns that are not compared:
#  - evaluated_at is generated at runtime and is not deterministic.
#  - explanation is free-text alert wording; the structured fields already
#    capture what the alert says, so the message itself is not checked.
IGNORED_COMPARISON_COLUMNS = {"evaluated_at", "explanation"}


def normalize(value, column=None):
    """Convert values into consistent comparable representations."""
    if is_null(value):
        return None

    # Normalize timestamp formatting (space vs T, optional fractional seconds).
    if column in (
        "window_start", "window_end", "event_time", "event_timestamp",
        "timestamp", "created_at"
    ):
        return normalize_timestamp(value)

    # Alert identifier naming convention: optional '-ALL-' placeholder.
    if column in ("alert_id", "related_alert_id"):
        return normalize_alert_id(value)

    # Arrays, including transaction-to-alert references.
    if isinstance(value, (list, tuple)):
        return normalize_array(value, column)
    if isinstance(value, dict):
        return json.dumps(value, sort_keys=True, default=str)

    # Timestamp objects.
    if isinstance(value, (pd.Timestamp, datetime, date)):
        return normalize_timestamp(value)

    # Boolean values.
    if column and (
        column.endswith("_triggered")
        or column in ("is_fraud", "blocked")
    ):
        return normalize_boolean(value)

    # Amount thresholds: round to two decimal places, then compare.
    if column in TWO_DECIMAL_COLUMNS:
        return normalize_decimal(value, places=2)

    # Numeric business fields may arrive from CSV as strings and from
    # Iceberg as integers/decimals. Normalize both representations alike.
    if column in NUMERIC_COLUMNS:
        return normalize_decimal(value)

    if isinstance(value, (int, float, Decimal)):
        return normalize_decimal(value)

    text = str(value).strip()
    if not text or text.lower() in ("nan", "none", "null"):
        return None

    if column == "related_alert_ids":
        return normalize_array(text, column)

    # Handle other array strings from CSV files.
    if text.startswith("[") and text.endswith("]"):
        return normalize_array(text, column)

    return text


# ============================================================
# LOAD ICEBERG TABLE WITHOUT PANDAS TIMESTAMP CONVERSION
# ============================================================

def load_iceberg_table(spark, table_name):

    print(f"\nLoading Iceberg table: {table_name}")

    df = spark.table(table_name)

    expressions = []

    for field in df.schema.fields:

        name = field.name
        data_type = field.dataType

        # Convert timestamps to strings inside Spark.
        if isinstance(data_type, TimestampType):
            expression = F.date_format(
                F.col(name),
                "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"
            ).alias(name)

        # Convert dates to strings.
        elif isinstance(data_type, DateType):
            expression = F.col(name).cast("string").alias(name)

        # Convert decimals to strings.
        elif isinstance(data_type, DecimalType):
            expression = F.col(name).cast("string").alias(name)

        # Convert complex types to JSON strings.
        elif isinstance(
            data_type,
            (ArrayType, MapType, StructType)
        ):
            expression = F.to_json(
                F.col(name)
            ).alias(name)

        # Convert binary values to strings.
        elif isinstance(data_type, BinaryType):
            expression = F.base64(
                F.col(name)
            ).alias(name)

        else:
            expression = F.col(name)

        expressions.append(expression)

    safe_df = df.select(*expressions)

    # Timestamp conversion has already happened inside Spark.
    return safe_df.toPandas()


def export_table_snapshot(dataframe, table_name, output_dir="tables"):
    """Save the Iceberg table snapshot read by the verifier as a CSV file."""
    os.makedirs(output_dir, exist_ok=True)

    # Turn catalog identifiers into filesystem-safe filenames.
    safe_name = re.sub(r"[^A-Za-z0-9_.-]+", "_", table_name)
    output_path = os.path.join(output_dir, f"{safe_name}.csv")

    dataframe.to_csv(output_path, index=False)
    print(f"Saved Iceberg table snapshot to: {output_path}")


# ============================================================
# COLUMN VALIDATION
# ============================================================

def validate_columns(expected, actual, required, name):

    print(f"\nChecking required columns: {name}")

    expected_missing = [
        col for col in required
        if col not in expected.columns
    ]

    actual_missing = [
        col for col in required
        if col not in actual.columns
    ]

    if expected_missing:
        print("Missing from expected data:", expected_missing)

    if actual_missing:
        print("Missing from actual data:", actual_missing)

    if expected_missing or actual_missing:
        print("COLUMN VALIDATION: FAIL")
        return False

    print("COLUMN VALIDATION: PASS")
    return True


# ============================================================
# COMPARE TABLES
# ============================================================

def compare_tables(expected, actual, keys, required, name):

    print("\n" + "=" * 60)
    print(name)
    print("=" * 60)

    if not validate_columns(expected, actual, required, name):
        return False

    if expected.empty or actual.empty:
        print("WARNING: One or both tables are empty.")

    # Compare every expected column except explicitly non-deterministic
    # runtime metadata (currently evaluated_at).
    ignored_present = [
        col for col in expected.columns
        if col in IGNORED_COMPARISON_COLUMNS
    ]
    if ignored_present:
        print("Ignored columns (not compared):", ignored_present)

    columns = [
        col for col in expected.columns
        if col not in IGNORED_COMPARISON_COLUMNS
    ]

    # Check actual data has every compared expected column.
    missing_columns = [
        col for col in columns
        if col not in actual.columns
    ]

    if missing_columns:
        print("Missing actual columns:", missing_columns)
        return False

    # Also check keys exist.
    for key in keys:
        if key not in columns:
            print("ERROR: Key column missing:", key)
            return False

    # Normalize both datasets.
    e = expected[columns].copy()
    a = actual[columns].copy()

    for col in columns:
        e[col] = e[col].map(
            lambda x: normalize(x, col)
        )

        a[col] = a[col].map(
            lambda x: normalize(x, col)
        )

    # Create key counters.
    expected_keys = [
        tuple(row)
        for row in e[keys].itertuples(
            index=False,
            name=None
        )
    ]

    actual_keys = [
        tuple(row)
        for row in a[keys].itertuples(
            index=False,
            name=None
        )
    ]

    expected_counter = Counter(expected_keys)
    actual_counter = Counter(actual_keys)

    missing = list(
        (expected_counter - actual_counter).elements()
    )

    unexpected = list(
        (actual_counter - expected_counter).elements()
    )

    expected_duplicates = sum(
        count - 1
        for count in expected_counter.values()
        if count > 1
    )

    actual_duplicates = sum(
        count - 1
        for count in actual_counter.values()
        if count > 1
    )

    # Compare rows using the ground truth as a partial specification:
    # a null/None value in an expected non-key column is a wildcard and
    # matches any actual value. Key columns remain exact because they identify
    # which actual row is being verified.
    expected_records = list(
        e.itertuples(index=False, name=None)
    )
    actual_records = list(
        a.itertuples(index=False, name=None)
    )
    column_positions = {col: i for i, col in enumerate(columns)}
    key_positions = [column_positions[key] for key in keys]

    actual_by_key = {}
    for actual_index, actual_record in enumerate(actual_records):
        actual_key = tuple(actual_record[i] for i in key_positions)
        actual_by_key.setdefault(actual_key, []).append(actual_index)

    used_actual_indices = set()
    unmatched_expected_records = []

    for expected_record in expected_records:
        expected_key = tuple(
            expected_record[i] for i in key_positions
        )
        candidate_indices = actual_by_key.get(expected_key, [])
        matched_index = None

        for actual_index in candidate_indices:
            if actual_index in used_actual_indices:
                continue

            actual_record = actual_records[actual_index]
            row_matches = True

            for position, expected_value in enumerate(expected_record):
                # Null in the ground truth means "not specified".
                if position in key_positions or expected_value is None:
                    continue
                if expected_value != actual_record[position]:
                    row_matches = False
                    break

            if row_matches:
                matched_index = actual_index
                break

        if matched_index is None:
            unmatched_expected_records.append(expected_record)
        else:
            used_actual_indices.add(matched_index)

    incorrect_rows = len(unmatched_expected_records)
    extra_rows = len(actual_records) - len(used_actual_indices)

    # Column-by-column diagnostics for rows whose keys match. Expected nulls
    # are wildcards here too, so they are not reported as mismatches.
    print("\nCOLUMN-WISE MISMATCH ANALYSIS")
    matched = e.merge(
        a,
        on=keys,
        how="inner",
        suffixes=("_expected", "_actual")
    )

    for col in columns:
        if col in keys:
            continue

        expected_col = f"{col}_expected"
        actual_col = f"{col}_actual"
        mismatch_examples = []
        mismatch_count = 0

        for _, row in matched.iterrows():
            expected_value = row[expected_col]
            actual_value = row[actual_col]

            if expected_value is not None and expected_value != actual_value:
                mismatch_count += 1
                if len(mismatch_examples) < 5:
                    mismatch_examples.append((
                        tuple(row[key] for key in keys),
                        expected_value,
                        actual_value
                    ))

        if mismatch_count:
            print(f"\nColumn: {col}")
            print(f"Mismatched values: {mismatch_count}")
            for key, expected_value, actual_value in mismatch_examples:
                print(f"  Key: {key}")
                print(f"    Expected: {expected_value}")
                print(f"    Actual  : {actual_value}")

    # Display results.
    print("\nExpected rows          :", len(e))
    print("Actual rows            :", len(a))
    print("Missing keys           :", len(missing))
    print("Unexpected keys        :", len(unexpected))
    print("Expected duplicate keys:", expected_duplicates)
    print("Actual duplicate keys  :", actual_duplicates)
    print("Incorrect rows         :", incorrect_rows)
    print("Extra rows             :", extra_rows)

    # Show a few examples if there are problems.
    if missing:
        print("\nSample missing keys:")
        for item in missing[:5]:
            print(" ", item)

    if unexpected:
        print("\nSample unexpected keys:")
        for item in unexpected[:5]:
            print(" ", item)

    if incorrect_rows:
        print("\nSample expected rows not matched:")
        for item in unmatched_expected_records[:5]:
            print(" ", item)

    passed = (
        len(missing) == 0
        and len(unexpected) == 0
        and expected_duplicates == 0
        and actual_duplicates == 0
        and incorrect_rows == 0
        and extra_rows == 0
    )

    print("\nRESULT:", "PASS" if passed else "FAIL")

    return passed


# ============================================================
# MAIN
# ============================================================

def main():

    parser = argparse.ArgumentParser(
        description="Fraud Monitoring Verification"
    )

    parser.add_argument("--run", required=True)

    parser.add_argument(
        "--expected-decisions",
        required=True
    )

    parser.add_argument(
        "--expected-alerts",
        required=True
    )

    parser.add_argument(
        "--actual-decisions",
        required=True
    )

    parser.add_argument(
        "--actual-alerts",
        required=True
    )

    args = parser.parse_args()

    # Create the report directory before redirecting output.
    os.makedirs("reports", exist_ok=True)
    report_path = f"reports/{args.run}_verification.txt"

    spark = None
    decision_pass = False
    alert_pass = False
    error_message = None

    # Redirect all Python stdout/stderr output to the report.
    # This includes the detailed checks, mismatch samples, exceptions,
    # traceback, and final summary.
    with open(report_path, "w", encoding="utf-8") as report_file:
        with redirect_stdout(report_file), redirect_stderr(report_file):

            try:

                spark = (
                    SparkSession.builder
                    .appName("FraudMonitoringVerifier")
                    .master("local[*]")
                    .config(
                        "spark.sql.session.timeZone",
                        "UTC"
                    )
                    .config(
                        "spark.sql.extensions",
                        "org.apache.iceberg.spark.extensions."
                        "IcebergSparkSessionExtensions"
                    )
                    .config(
                        "spark.sql.catalog.fraud",
                        "org.apache.iceberg.spark.SparkCatalog"
                    )
                    .config(
                        "spark.sql.catalog.fraud.type",
                        "hadoop"
                    )
                    .config(
                        "spark.sql.catalog.fraud.warehouse",
                        "hdfs://10.160.241.234:9000/warehouse/fraud_monitoring"
                    )
                    .getOrCreate()
                )

                print("\n" + "=" * 60)
                print("FRAUD MONITORING VERIFICATION")
                print("Run:", args.run)
                print("=" * 60)

                # ----------------------------------------------------
                # Read expected CSV files.
                # ----------------------------------------------------

                expected_decisions = pd.read_csv(
                    args.expected_decisions,
                    dtype=str,
                    keep_default_na=False
                )

                expected_alerts = pd.read_csv(
                    args.expected_alerts,
                    dtype=str,
                    keep_default_na=False
                )

                # ----------------------------------------------------
                # Read actual Iceberg tables.
                # ----------------------------------------------------

                actual_decisions = load_iceberg_table(
                    spark,
                    args.actual_decisions
                )

                actual_alerts = load_iceberg_table(
                    spark,
                    args.actual_alerts
                )

                # ----------------------------------------------------
                # Save copies of the Iceberg tables read by this run.
                # ----------------------------------------------------

                export_table_snapshot(
                    actual_decisions,
                    args.actual_decisions
                )
                export_table_snapshot(
                    actual_alerts,
                    args.actual_alerts
                )

                # ----------------------------------------------------
                # Compare transaction decisions.
                # ----------------------------------------------------

                decision_pass = compare_tables(
                    expected_decisions,
                    actual_decisions,
                    DECISION_KEYS,
                    DECISION_REQUIRED,
                    "TRANSACTION DECISIONS"
                )

                # ----------------------------------------------------
                # Compare account risk alerts.
                # ----------------------------------------------------

                alert_pass = compare_tables(
                    expected_alerts,
                    actual_alerts,
                    ALERT_KEYS,
                    ALERT_REQUIRED,
                    "ACCOUNT RISK ALERTS"
                )

            except Exception as error:

                error_message = str(error)

                print("\nVERIFICATION ERROR:")
                print(error_message)

                import traceback
                traceback.print_exc()

            finally:

                if spark is not None:
                    try:
                        spark.stop()
                    except Exception as stop_error:
                        print("\nERROR WHILE STOPPING SPARK:")
                        print(str(stop_error))
                        import traceback
                        traceback.print_exc()
                        if error_message is None:
                            error_message = str(stop_error)

            # --------------------------------------------------------
            # Final result.
            # --------------------------------------------------------

            final_result = (
                decision_pass
                and alert_pass
                and error_message is None
            )

            print("\n" + "=" * 60)
            print("FRAUD MONITORING VERIFICATION REPORT")
            print("=" * 60)
            print(f"Run: {args.run}")
            print(
                "Transaction verification:",
                "PASS" if decision_pass else "FAIL"
            )
            print(
                "Alert verification:",
                "PASS" if alert_pass else "FAIL"
            )
            print(
                "FINAL RESULT:",
                "PASS" if final_result else "FAIL"
            )

            if error_message:
                print("ERROR:", error_message)

            print("\nFull report saved to:", report_path)

    # Exit only after the report file has been closed.
    if not final_result:
        sys.exit(1)


if __name__ == "__main__":
    main()
