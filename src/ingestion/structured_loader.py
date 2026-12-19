"""
Structured Data Loader & Validator (Phase 7.1)

Loads CSV, multi-sheet Excel (.xlsx), and nested JSON files into clean
pandas DataFrames while preserving all original data (including duplicates
and missing values), inferring column schemas and statistics, and generating
a structured validation report.
"""

import hashlib
import json
from pathlib import Path
from typing import Any

import pandas as pd

SUPPORTED_STRUCTURED_EXTENSIONS = {".csv", ".xlsx", ".json"}


def _clean_column_names(columns: list[Any]) -> list[str]:
    """Ensure every column name is a unique, non-empty string."""
    cleaned: list[str] = []
    seen: dict[str, int] = {}

    for idx, col in enumerate(columns):
        name = str(col).strip() if col is not None else ""
        if not name or name.lower() == "nan":
            name = f"column_{idx + 1}"

        if name in seen:
            seen[name] += 1
            unique_name = f"{name}_{seen[name]}"
        else:
            seen[name] = 1
            unique_name = name
        cleaned.append(unique_name)

    return cleaned


def _serialize_nested_cells(df: pd.DataFrame) -> pd.DataFrame:
    """
    Preserve nested lists and dicts inside DataFrame cells as JSON strings,
    and add a `<col>_count` helper column for array columns so array sizes
    remain directly queryable without losing the original array values.
    """
    result = df.copy()
    extra_cols: dict[str, list[int | None]] = {}

    for col in list(result.columns):
        series = result[col]
        has_list = series.apply(lambda v: isinstance(v, list)).any()
        has_nested = has_list or series.apply(lambda v: isinstance(v, dict)).any()

        if has_list:
            count_col = f"{col}_count"
            if count_col not in result.columns:
                extra_cols[count_col] = [
                    len(v) if isinstance(v, list) else None for v in series
                ]

        if has_nested:
            result[col] = series.apply(
                lambda v: json.dumps(v, ensure_ascii=False)
                if isinstance(v, (list, dict))
                else v
            )

    for count_col, values in extra_cols.items():
        result[count_col] = values

    return result


def _infer_logical_dtype(series: pd.Series) -> str:
    """Map a pandas Series to a clean logical type: integer, float, boolean, datetime, or string."""
    non_null = series.dropna()
    if non_null.empty:
        return "string"

    if pd.api.types.is_bool_dtype(series):
        return "boolean"
    if pd.api.types.is_integer_dtype(series):
        return "integer"
    if pd.api.types.is_float_dtype(series):
        # Check if all non-null floats are whole numbers (e.g., from columns with NaNs)
        if (non_null % 1 == 0).all():
            return "integer"
        return "float"
    if pd.api.types.is_datetime64_any_dtype(series):
        return "datetime"

    # Try parsing string/object columns as datetime when values look like dates
    sample = non_null.astype(str).head(20)
    looks_like_date = sample.str.match(
        r"^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2})?)?"
    ).all()
    if looks_like_date:
        try:
            pd.to_datetime(non_null, format="mixed", errors="raise")
            return "datetime"
        except (ValueError, TypeError):
            pass

    return "string"


def _to_json_scalar(value: Any) -> Any:
    """Convert numpy/pandas scalars to native Python JSON-serializable values."""
    if value is None or pd.isna(value):
        return None
    if hasattr(value, "item"):
        return value.item()
    if isinstance(value, pd.Timestamp):
        return value.isoformat()
    return value


def extract_schema_and_stats(df: pd.DataFrame) -> list[dict[str, Any]]:
    """Infer column names, logical data types, null counts, and basic statistics."""
    schema: list[dict[str, Any]] = []

    for col in df.columns:
        series = df[col]
        logical_type = _infer_logical_dtype(series)
        non_null = series.dropna()
        null_count = int(series.isna().sum())
        non_null_count = int(non_null.shape[0])
        unique_count = int(non_null.nunique()) if non_null_count > 0 else 0
        samples = [_to_json_scalar(v) for v in non_null.head(3).tolist()]

        col_info: dict[str, Any] = {
            "name": str(col),
            "dtype": logical_type,
            "non_null_count": non_null_count,
            "null_count": null_count,
            "unique_count": unique_count,
            "sample_values": samples,
        }

        if logical_type in {"integer", "float"} and non_null_count > 0:
            col_info["min"] = _to_json_scalar(non_null.min())
            col_info["max"] = _to_json_scalar(non_null.max())
        elif logical_type == "datetime" and non_null_count > 0:
            parsed = pd.to_datetime(non_null, format="mixed", errors="coerce").dropna()
            if not parsed.empty:
                col_info["min"] = parsed.min().isoformat()
                col_info["max"] = parsed.max().isoformat()

        schema.append(col_info)

    return schema


def validate_dataframe(df: pd.DataFrame, label: str = "dataset") -> dict[str, Any]:
    """
    Inspect a DataFrame for missing values and duplicate rows without
    silently dropping or altering any original records.
    """
    missing_by_col = {
        str(col): int(count)
        for col, count in df.isna().sum().items()
        if int(count) > 0
    }
    total_missing = sum(missing_by_col.values())
    duplicate_rows = int(df.duplicated().sum())

    warnings: list[str] = []
    if total_missing > 0:
        cols_str = ", ".join(f"{k} ({v})" for k, v in missing_by_col.items())
        warnings.append(f"{label}: Missing values detected in columns: {cols_str}.")
    if duplicate_rows > 0:
        warnings.append(f"{label}: Found {duplicate_rows} exact duplicate row(s).")

    return {
        "row_count": int(df.shape[0]),
        "column_count": int(df.shape[1]),
        "missing_values_by_column": missing_by_col,
        "total_missing_values": total_missing,
        "duplicate_row_count": duplicate_rows,
        "warnings": warnings,
    }


def compute_dataframe_hash(df: pd.DataFrame, sheet_name: str | None = None) -> str:
    """Compute a deterministic SHA-256 hash for a DataFrame's columns and rows."""
    records = df.to_json(orient="records", date_format="iso")
    raw = f"{sheet_name or ''}::{list(df.columns)}::{records}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _build_dataset_entry(
    file_name: str,
    file_type: str,
    df: pd.DataFrame,
    sheet_name: str | None = None,
) -> dict[str, Any]:
    """Normalize columns, compute schema/validation, and package a dataset dict."""
    normalized_df = df.copy()
    normalized_df.columns = _clean_column_names(list(normalized_df.columns))
    normalized_df = _serialize_nested_cells(normalized_df)

    label = f"{file_name} [{sheet_name}]" if sheet_name else file_name
    schema = extract_schema_and_stats(normalized_df)
    validation = validate_dataframe(normalized_df, label=label)
    content_hash = compute_dataframe_hash(normalized_df, sheet_name=sheet_name)

    return {
        "file_name": file_name,
        "file_type": file_type,
        "sheet_name": sheet_name,
        "dataframe": normalized_df,
        "schema": schema,
        "validation": validation,
        "content_hash": content_hash,
    }


def _load_csv(path: Path) -> list[dict[str, Any]]:
    if path.stat().st_size == 0:
        raise RuntimeError(f"CSV file '{path.name}' is empty.")

    last_err: Exception | None = None
    for encoding in ("utf-8", "latin-1"):
        try:
            df = pd.read_csv(path, encoding=encoding)
            if df.empty or df.shape[1] == 0:
                raise RuntimeError(f"CSV file '{path.name}' contains no rows or columns.")
            return [_build_dataset_entry(path.name, "csv", df)]
        except RuntimeError:
            raise
        except Exception as exc:
            last_err = exc

    raise RuntimeError(f"Failed to parse CSV '{path.name}': {last_err}") from last_err


def _load_excel(path: Path) -> list[dict[str, Any]]:
    if path.stat().st_size == 0:
        raise RuntimeError(f"Excel file '{path.name}' is empty.")

    try:
        sheets: dict[str, pd.DataFrame] = pd.read_excel(
            path,
            sheet_name=None,
            engine="openpyxl",
        )
    except Exception as exc:
        raise RuntimeError(f"Failed to read Excel file '{path.name}': {exc}") from exc

    entries: list[dict[str, Any]] = []
    for sheet_name, df in sheets.items():
        if df.empty or df.shape[1] == 0:
            continue
        entries.append(
            _build_dataset_entry(path.name, "xlsx", df, sheet_name=str(sheet_name))
        )

    if not entries:
        raise RuntimeError(f"Excel file '{path.name}' has no non-empty sheets.")
    return entries


def _load_json(path: Path) -> list[dict[str, Any]]:
    raw_text = path.read_text(encoding="utf-8", errors="ignore").strip()
    if not raw_text:
        raise RuntimeError(f"JSON file '{path.name}' is empty.")

    try:
        data = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"Invalid JSON format in '{path.name}': {exc}") from exc

    if isinstance(data, list):
        if not data:
            raise RuntimeError(f"JSON file '{path.name}' contains an empty array.")
        if all(isinstance(item, dict) for item in data):
            df = pd.json_normalize(data, sep=".")
        else:
            df = pd.DataFrame({"value": data})
    elif isinstance(data, dict):
        if not data:
            raise RuntimeError(f"JSON file '{path.name}' contains an empty object.")
        # Check if the root dict wraps a primary list-of-dicts (e.g. {"dept": "eng", "records": [...]})
        list_of_dict_keys = [
            k
            for k, v in data.items()
            if isinstance(v, list) and v and all(isinstance(item, dict) for item in v)
        ]
        scalar_meta = [
            k for k, v in data.items() if not isinstance(v, (list, dict))
        ]
        if len(list_of_dict_keys) == 1:
            record_key = list_of_dict_keys[0]
            df = pd.json_normalize(
                data,
                record_path=[record_key],
                meta=scalar_meta,
                sep=".",
                errors="ignore",
            )
        else:
            df = pd.json_normalize([data], sep=".")
    else:
        raise RuntimeError(
            f"Unsupported JSON root type in '{path.name}': expected object or array."
        )

    if df.empty or df.shape[1] == 0:
        raise RuntimeError(f"JSON file '{path.name}' produced an empty table.")

    return [_build_dataset_entry(path.name, "json", df)]


def load_structured_file(file_path: str | Path) -> list[dict[str, Any]]:
    """
    Load a CSV, Excel (.xlsx), or JSON file and return one dataset dictionary per table/sheet.

    Each returned dictionary contains:
      - file_name, file_type, sheet_name
      - dataframe (pandas.DataFrame with original rows preserved)
      - schema (column names, inferred types, null/unique counts, min/max, samples)
      - validation (row/column counts, missing values, duplicate rows, warnings)
      - content_hash (SHA-256)
    """
    path = Path(file_path)
    if not path.is_file():
        raise FileNotFoundError(f"Structured file not found: {path}")

    suffix = path.suffix.lower()
    if suffix == ".csv":
        return _load_csv(path)
    if suffix == ".xlsx":
        return _load_excel(path)
    if suffix == ".json":
        return _load_json(path)

    raise ValueError(
        f"Unsupported structured file type '{suffix}'. Only .csv, .xlsx, and .json are supported."
    )


def summarize_structured_dataset(dataset: dict[str, Any]) -> str:
    """Create a concise human-readable text summary of a loaded dataset."""
    val = dataset["validation"]
    sheet_part = f" (Sheet: {dataset['sheet_name']})" if dataset.get("sheet_name") else ""
    cols_desc = ", ".join(f"{c['name']} ({c['dtype']})" for c in dataset["schema"])
    return (
        f"Dataset: {dataset['file_name']}{sheet_part} | "
        f"Rows: {val['row_count']}, Columns: {val['column_count']} | "
        f"Schema: {cols_desc}"
    )

