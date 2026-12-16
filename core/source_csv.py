"""Finds out how to read a third party CSV before loading it."""
import re


def file_format(content: bytes) -> tuple[str, str]:
    """Encoding and separator, from the whole file and from the first line."""
    try:
        content.decode("utf-8")
        encoding_name = "UTF-8"
    except UnicodeDecodeError:
        encoding_name = "ISO-8859-1"
    header = content.split(b"\n", 1)[0]
    return encoding_name, ";" if header.count(b";") >= header.count(b",") else ","


def delta_column_name(name: str) -> str:
    # Delta rejects these characters in a column name.
    return re.sub(r"[ ,;{}()\n\t=]+", "_", name.strip().lstrip("\ufeff"))
