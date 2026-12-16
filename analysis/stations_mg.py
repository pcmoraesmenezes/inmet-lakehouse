"""Compara, por codigo de estacao, quais estacoes de MG existem em cada ano."""
import re
from pathlib import Path

MG_CSV_DIR = Path(__file__).resolve().parent.parent / "work" / "csv_mg"
NOME = re.compile(r"INMET_\w+_MG_(?P<station_code>[A-Z]\d+)_(?P<name>.+)_(?P<ini>\d\d-\d\d-\d{4})_A_(?P<fim>\d\d-\d\d-\d{4})\.CSV", re.I)


def ler() -> tuple[dict[str, dict[int, tuple[str, str]]], dict[str, set[str]]]:
    por_cod: dict[str, dict[int, tuple[str, str]]] = {}
    nomes: dict[str, set[str]] = {}
    for pasta in sorted(MG_CSV_DIR.iterdir()):
        year = int(pasta.name)
        for arq in pasta.glob("*"):
            m = NOME.fullmatch(arq.name)
            if not m:
                print("nome fora do padrao:", year, arq.name)
                continue
            por_cod.setdefault(m["station_code"], {})[year] = (m["ini"], m["fim"])
            nomes.setdefault(m["station_code"], set()).add(m["name"])
    return por_cod, nomes


def main() -> None:
    por_cod, nomes = ler()
    anos = sorted({a for v in por_cod.values() for a in v})
    print("estacoes distintas:", len(por_cod))
    print("por ano:", {a: sum(a in v for v in por_cod.values()) for a in anos})
    print("\nlinha do tempo (x = tem arquivo)  " + " ".join(str(a)[2:] for a in anos))
    irregulares = []
    for station_code in sorted(por_cod, key=lambda c: (min(por_cod[c]), c)):
        presenca = por_cod[station_code]
        marca = " ".join(" x" if a in presenca else " ." for a in anos)
        lacuna = any(a not in presenca for a in range(min(presenca), max(presenca) + 1))
        if len(presenca) < len(anos):
            print(f"{station_code:5} {sorted(nomes[station_code])[0][:22]:22} {marca}{'  VOLTA' if lacuna else ''}")
        for a, (ini, fim) in presenca.items():
            if ini != f"01-01-{a}" or fim != f"31-12-{a}":
                irregulares.append((station_code, a, ini, fim))
    print("\ncobertura diferente do ano cheio:", len(irregulares), "arquivos")
    for r in irregulares[:12]:
        print("  ", r)
    print("\ncodigo com mais de um nome:", {c: sorted(n) for c, n in nomes.items() if len(n) > 1})


if __name__ == "__main__":
    main()
