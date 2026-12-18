from types import SimpleNamespace

from drills import faults
from core.intake import MEASURE_HEADERS, inspect_delivery, republication_problems, unit_problems

FILE_NAME = "INMET_SE_MG_A502_BARBACENA_01-01-2024_A_31-12-2024.CSV"


def source_file() -> bytes:
    header = ["REGIAO:;SE", "UF:;MG", "ESTACAO:;BARBACENA", "CODIGO (WMO):;A502", "LATITUDE:;-21,22",
                 "LONGITUDE:;-43,76", "ALTITUDE:;1168,76", "DATA DE FUNDACAO:;05/12/02",
                 ";".join(["Data", "Hora UTC", *MEASURE_HEADERS]) + ";"]
    data_rows = [f"2024/01/01;{h:02d}00 UTC;0;887,7;887,7;887;1;{20 + h / 10};16;20;20;19;16;93;77;79;90;5;2,{h % 10};"
             for h in range(24)]
    return "\r\n".join(header + data_rows).encode("latin-1")


def problems(fault) -> list[str]:
    return inspect_delivery(fault({FILE_NAME: source_file()}).items())[0]


def test_good_file_passes_and_returns_station_data():
    found, stations = inspect_delivery({FILE_NAME: source_file()}.items())
    assert found == []
    assert (stations["A502"].alt, stations["A502"].rows) == (1168.76, 24)


def test_file_faults_are_rejected():
    for fault in (faults.new_column, faults.new_date_format, faults.truncated_file, faults.station_under_another_name):
        assert problems(fault), fault.__name__


def test_republication_reports_altitude_missing_station_and_lost_row():
    published = inspect_delivery({FILE_NAME: source_file()}.items())[1]
    altered = inspect_delivery(faults.changed_altitude({FILE_NAME: source_file()}).items())[1]
    assert "altitude" in republication_problems(altered, published)[0]
    assert republication_problems({}, published) == ["A502: published and missing from the delivery"]
    smallest = {"A502": SimpleNamespace(**{**vars(published["A502"]), "rows": 23})}
    assert republication_problems(smallest, published) == ["A502: 24 rows published and 23 in the delivery"]


def test_swapped_unit_leaves_the_ratio_and_a_normal_year_does_not():
    assert unit_problems({"wind_speed_ms": 2.1}, {"wind_speed_ms": 2.0}) == []
    assert unit_problems({"wind_speed_ms": 7.2}, {"wind_speed_ms": 2.0})
    assert unit_problems({"wind_speed_ms": None}, {"wind_speed_ms": 2.0})
