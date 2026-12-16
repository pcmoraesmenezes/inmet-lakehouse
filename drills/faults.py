"""Damages a copy of real files on purpose, one fault at a time. Takes and returns {name: content}."""

# Position of each measure in the data line.
TEMPERATURE_FIELD, WIND_FIELD = 7, 18


def _linhas(conteudo: bytes) -> list[bytes]:
    return conteudo.splitlines()


def _join_lines(linhas: list[bytes]) -> bytes:
    return b"\r\n".join(linhas) + b"\r\n"


def _on_first_file(arquivos: dict, mudar) -> dict:
    name = sorted(arquivos)[0]
    return {**arquivos, name: _join_lines(mudar(_linhas(arquivos[name])))}


def _first_measured_line(linhas: list[bytes]) -> int:
    return next(i for i, l in enumerate(linhas[9:], 9) if all(l.split(b";")[c] for c in (TEMPERATURE_FIELD, WIND_FIELD)))


def new_column(arquivos: dict) -> dict:
    return _on_first_file(arquivos, lambda ls: ls[:8] + [ls[8] + b"INSOLACAO (H);"] + [l + b"1;" for l in ls[9:]])


def duplicated_line(arquivos: dict) -> dict:
    def mudar(ls):
        i = _first_measured_line(ls)
        return ls[:i + 1] + ls[i:]
    return _on_first_file(arquivos, mudar)


def changed_altitude(arquivos: dict) -> dict:
    def mudar(ls):
        return [b"ALTITUDE:;9999" if l.startswith(b"ALTITUDE") else l for l in ls]
    return _on_first_file(arquivos, mudar)


def swapped_unit(arquivos: dict) -> dict:
    """Wind in km/h with the header still saying m/s, in every file."""
    def converter(linha: bytes) -> bytes:
        campos = linha.split(b";")
        if campos[WIND_FIELD] not in (b"", b"-9999"):
            campos[WIND_FIELD] = f"{float(campos[WIND_FIELD].replace(b',', b'.')) * 3.6:.1f}".replace(".", ",").encode()
        return b";".join(campos)
    return {name: _join_lines(_linhas(c)[:9] + [converter(l) for l in _linhas(c)[9:]]) for name, c in arquivos.items()}


def new_date_format(arquivos: dict) -> dict:
    def inverter(linha: bytes) -> bytes:
        data, resto = linha.split(b";", 1)
        return b"/".join(reversed(data.replace(b"-", b"/").split(b"/"))) + b";" + resto
    return _on_first_file(arquivos, lambda ls: ls[:9] + [inverter(l) for l in ls[9:]])


def truncated_file(arquivos: dict) -> dict:
    name = sorted(arquivos)[0]
    return {**arquivos, name: arquivos[name][:len(arquivos[name]) * 6 // 10]}


def station_under_another_name(arquivos: dict) -> dict:
    name = sorted(arquivos)[0]
    station_code = name.split("_")[3]
    return {**arquivos, name.replace(station_code, "A999"): arquivos[name]}


def out_of_range_value(arquivos: dict) -> dict:
    def mudar(ls):
        i = _first_measured_line(ls)
        campos = ls[i].split(b";")
        campos[TEMPERATURE_FIELD] = b"999"
        return ls[:i] + [b";".join(campos)] + ls[i + 1:]
    return _on_first_file(arquivos, mudar)


# The ones that block the year come first; the last one is the only one that removes a row from gold.
FAULTS = [new_column, changed_altitude, swapped_unit, new_date_format, truncated_file,
          station_under_another_name, duplicated_line, out_of_range_value]
