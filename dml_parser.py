import re


_COL_PATTERN = re.compile(
    r"^\s*(\w+)\s*,\s*'([^']*)'\s*,\s*(\w+(?:\s*\(\s*\d+\s*,\s*\d+\s*\))?)\s*,\s*(NOT\s+NULL|NULL)\s*$",
    re.IGNORECASE,
)


def _decode_delimiter(raw: str) -> str:
    """Resolve escape sequences in the delimiter string (e.g. \\n → newline)."""
    return raw.encode("raw_unicode_escape").decode("unicode_escape")


def parse_raw_dml(raw_dml: str) -> list[dict]:
    """
    Parse a raw_dml string into an ordered list of column definitions.

    raw_dml format (columns separated by |sdw|):
        col_name, 'delimiter', data_type, NULL|NOT NULL |sdw| ...

    Returns:
        [{"name": str, "delimiter": str, "data_type": str, "nullable": bool}, ...]
    """
    columns = []
    for col_def in raw_dml.split("|sdw|"):
        col_def = col_def.strip()
        if not col_def:
            continue
        m = _COL_PATTERN.match(col_def)
        if not m:
            raise ValueError(f"Unrecognised column definition: {col_def!r}")
        name, raw_delim, data_type, nullable_token = m.groups()
        columns.append({
            "name": name,
            "delimiter": _decode_delimiter(raw_delim),
            "data_type": data_type.upper(),
            "nullable": nullable_token.upper() == "NULL",
        })
    if not columns:
        raise ValueError("raw_dml produced no column definitions.")
    return columns
