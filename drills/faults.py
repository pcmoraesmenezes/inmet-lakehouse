"""Damages a copy of real files on purpose, one fault at a time. Takes and returns {name: content}."""

# Position of each measure in the data line.
TEMPERATURE_FIELD, WIND_FIELD = 7, 18


def _lines(content: bytes) -> list[bytes]:
    return content.splitlines()


def _join_lines(rows: list[bytes]) -> bytes:
    return b"\r\n".join(rows) + b"\r\n"


def _on_first_file(source_files: dict, change) -> dict:
    name = sorted(source_files)[0]
    return {**source_files, name: _join_lines(change(_lines(source_files[name])))}


def _first_measured_line(rows: list[bytes]) -> int:
    return next(i for i, l in enumerate(rows[9:], 9) if all(l.split(b";")[c] for c in (TEMPERATURE_FIELD, WIND_FIELD)))


def new_column(source_files: dict) -> dict:
    return _on_first_file(source_files, lambda ls: ls[:8] + [ls[8] + b"INSOLACAO (H);"] + [l + b"1;" for l in ls[9:]])


def duplicated_line(source_files: dict) -> dict:
    def change(ls):
        i = _first_measured_line(ls)
        return ls[:i + 1] + ls[i:]
    return _on_first_file(source_files, change)


def changed_altitude(source_files: dict) -> dict:
    def change(ls):
        return [b"ALTITUDE:;9999" if l.startswith(b"ALTITUDE") else l for l in ls]
    return _on_first_file(source_files, change)


def swapped_unit(source_files: dict) -> dict:
    """Wind in km/h with the header still saying m/s, in every file."""
    def convert(row: bytes) -> bytes:
        fields = row.split(b";")
        if fields[WIND_FIELD] not in (b"", b"-9999"):
            fields[WIND_FIELD] = f"{float(fields[WIND_FIELD].replace(b',', b'.')) * 3.6:.1f}".replace(".", ",").encode()
        return b";".join(fields)
    return {name: _join_lines(_lines(c)[:9] + [convert(l) for l in _lines(c)[9:]]) for name, c in source_files.items()}


def new_date_format(source_files: dict) -> dict:
    def invert(row: bytes) -> bytes:
        date_part, rest = row.split(b";", 1)
        return b"/".join(reversed(date_part.replace(b"-", b"/").split(b"/"))) + b";" + rest
    return _on_first_file(source_files, lambda ls: ls[:9] + [invert(l) for l in ls[9:]])


def truncated_file(source_files: dict) -> dict:
    name = sorted(source_files)[0]
    return {**source_files, name: source_files[name][:len(source_files[name]) * 6 // 10]}


def station_under_another_name(source_files: dict) -> dict:
    name = sorted(source_files)[0]
    station_code = name.split("_")[3]
    return {**source_files, name.replace(station_code, "A999"): source_files[name]}


def out_of_range_value(source_files: dict) -> dict:
    def change(ls):
        i = _first_measured_line(ls)
        fields = ls[i].split(b";")
        fields[TEMPERATURE_FIELD] = b"999"
        return ls[:i] + [b";".join(fields)] + ls[i + 1:]
    return _on_first_file(source_files, change)


# The ones that block the year come first; the last one is the only one that removes a row from gold.
FAULTS = [new_column, changed_altitude, swapped_unit, new_date_format, truncated_file,
          station_under_another_name, duplicated_line, out_of_range_value]
