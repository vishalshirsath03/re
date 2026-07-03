import re

_FIXED_COL_PATTERN = re.compile(
    r"^\s*(\w+)\s*,\s*([\d.]+)\s*,\s*(\w+(?:\s*\(\s*\d+\s*,\s*\d+\s*\))?)\s*,\s*(NOT\s+NULL|NULL)\s*$",
    re.IGNORECASE,
)


def parse_fixed_width_dml(raw_dml: str) -> list[dict]:
    """
    Parse a fixed-width raw_dml string into an ordered list of column definitions.

    Format (columns separated by |sdw|):
        column_name, length, data_type, NULL|NOT NULL |sdw| ...
        newline,\\n   <- optional row-terminator marker, ignored

    data_type may be plain ('DECIMAL') or parameterised ('DECIMAL(10,2)').

    Returns:
        [{"name": str, "length": int, "data_type": str, "nullable": bool}, ...]
    """
    columns = []
    for col_def in raw_dml.split("|sdw|"):
        col_def = col_def.strip()
        if not col_def:
            continue

        # Skip the newline row-terminator entry
        if col_def.lower().startswith("newline"):
            continue

        m = _FIXED_COL_PATTERN.match(col_def)
        if not m:
            raise ValueError(f"Unrecognised fixed-width column definition: {col_def!r}")

        name, raw_length, data_type, nullable_token = m.groups()
        length = int(float(raw_length))
        data_type = data_type.strip()

        # For plain DECIMAL/NUMERIC, derive precision from the column length (scale=0
        # since fixed-width fields don't encode a decimal point).
        if data_type.upper() in ("DECIMAL", "NUMERIC"):
            data_type = f"DECIMAL({length},0)"

        columns.append({
            "name": name,
            "length": length,
            "data_type": data_type,
            "nullable": nullable_token.upper() == "NULL",
        })

    if not columns:
        raise ValueError("raw_dml produced no column definitions.")

    return columns
