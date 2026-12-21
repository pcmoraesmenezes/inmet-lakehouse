import json
import zipfile

from core import source_files

CSV = "\n".join([f"K{i};V{i}" for i in range(8)] + ["Data;Hora;Valor", "2024-01-01;0000;1,5", "2024-01-01;0100;2,5"])


def raw_folder_with_one_year(tmp_path):
    archive = tmp_path / "zips" / "2024" / "run.zip"
    archive.parent.mkdir(parents=True)
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr("INMET_SE_MG_A502_BARBACENA_01-01-2024_A_31-12-2024.CSV", CSV.encode("latin-1"))
        z.writestr("INMET_N_AM_A101_MANAUS_01-01-2024_A_31-12-2024.CSV", CSV.encode("latin-1"))
    (tmp_path / "manifest.jsonl").write_text(
        json.dumps({"year": 2024, "source_file": "zips/2024/run.zip"}) + "\n", encoding="utf-8")


def test_the_zip_is_found_relative_to_the_raw_folder(tmp_path, monkeypatch):
    raw_folder_with_one_year(tmp_path)
    monkeypatch.setattr(source_files, "RAW", tmp_path)
    names = [name for name, _ in source_files.read_from_zip(2024)]
    assert len(names) == 2


def test_state_filter_keeps_only_that_state(tmp_path, monkeypatch):
    raw_folder_with_one_year(tmp_path)
    monkeypatch.setattr(source_files, "RAW", tmp_path)
    (name, (metadata, rows)), = source_files.read_from_zip(2024, "MG")
    assert "_MG_" in name and metadata[0] == "V0" and rows == [["2024-01-01", "0000", "1,5"], ["2024-01-01", "0100", "2,5"]]
