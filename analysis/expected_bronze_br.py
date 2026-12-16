"""Expected values of the national bronze: CSV files and non empty lines per year and state, counted from the zips.

Bronze keeps every text line of every CSV, so the expected value is the number of non empty lines.
Usage: python3 analysis/expected_bronze_br.py
"""
import json
import re
from collections import defaultdict
from pathlib import Path
import zipfile

ROOT = Path(__file__).resolve().parent.parent
SAIDA = Path(__file__).resolve().parent / "expected_bronze_br.json"
NOME = re.compile(r"^INMET_[A-Z]+_(?P<state>[A-Z]{2})_[A-Z]\d+_", re.I)
QUEBRA_DE_LINHA = re.compile(rb"\r\n|\n|\r")


def contar_ano(caminho_zip: Path) -> tuple[dict, list[str]]:
    por_uf: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    fora = []
    with zipfile.ZipFile(caminho_zip) as z:
        for membro in z.infolist():
            name = Path(membro.filename).name
            if membro.is_dir() or not name.upper().endswith(".CSV"):
                continue
            casa = NOME.match(name)
            if not casa:
                fora.append(name)
                continue
            linhas = sum(1 for l in QUEBRA_DE_LINHA.split(z.read(membro)) if l.strip())
            contagem = por_uf[casa["state"].upper()]
            contagem[0] += 1
            contagem[1] += linhas
    return dict(por_uf), fora


def resumir(por_uf: dict) -> dict:
    return {"csv": sum(c for c, _ in por_uf.values()),
            "linhas": sum(l for _, l in por_uf.values()),
            "por_uf": {state: {"csv": c, "linhas": l} for state, (c, l) in sorted(por_uf.items())}}


def main() -> None:
    gabarito, fora_do_padrao = {}, []
    for registro in (json.loads(l) for l in (ROOT / "raw" / "manifest.jsonl").read_text(encoding="utf-8").splitlines()):
        por_uf, fora = contar_ano(ROOT / registro["arquivo"])
        fora_do_padrao += fora
        gabarito[registro["year"]] = resumir(por_uf)
        print(f"{registro['year']}: {gabarito[registro['year']]['csv']} CSV, {gabarito[registro['year']]['linhas']} rows, "
              f"MG {por_uf.get('MG', [0, 0])[0]} CSV and {por_uf.get('MG', [0, 0])[1]} rows", flush=True)
    SAIDA.write_text(json.dumps(gabarito, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(f"total: {sum(g['csv'] for g in gabarito.values())} CSV, {sum(g['linhas'] for g in gabarito.values())} rows, "
          f"MG {sum(g['por_uf']['MG']['linhas'] for g in gabarito.values())} rows")
    print(f"outside the name pattern: {len(fora_do_padrao)} {fora_do_padrao[:5]}")


if __name__ == "__main__":
    main()
