"""Exploratory analysis of the MG CSV structure: schema, formats, missing values, key and coverage, fixing nothing."""
import json
import re
import unicodedata
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MG_CSV_DIR = ROOT / "work" / "csv_mg"
SAIDA = ROOT / "work" / "eda_schema.json"
NOME = re.compile(r"INMET_\w+_MG_(?P<station_code>[A-Z]\d+)_.+_(?P<ini>\d\d-\d\d-\d{4})_A_(?P<fim>\d\d-\d\d-\d{4})\.CSV", re.I)
DATA_ISO = re.compile(r"\d{4}-\d\d-\d\d")
DATA_BARRA = re.compile(r"\d{4}/\d\d/\d\d")
HORA_DOIS_PONTOS = re.compile(r"\d\d:\d\d")
HORA_UTC = re.compile(r"\d{4} UTC")


def sem_acento(texto: str) -> str:
    return "".join(c for c in unicodedata.normalize("NFD", texto) if unicodedata.category(c) != "Mn").upper()


def numero(texto: str) -> float | None:
    try:
        return float(texto.replace(",", "."))
    except ValueError:
        return None


def dias(ini: str, fim: str) -> int:
    d, m, a = (int(x) for x in ini.split("-"))
    d2, m2, a2 = (int(x) for x in fim.split("-"))
    return (date(a2, m2, d2) - date(a, m, d)).days + 1


def classe_data(v: str) -> str:
    return "iso" if DATA_ISO.fullmatch(v) else "barra" if DATA_BARRA.fullmatch(v) else "outra"


def classe_hora(v: str) -> str:
    return "hh:mm" if HORA_DOIS_PONTOS.fullmatch(v) else "hhmm UTC" if HORA_UTC.fullmatch(v) else "outra"


def chave_normalizada(data: str, hora: str) -> str:
    return data.replace("/", "-") + " " + hora.replace(":", "").replace(" UTC", "")


def ler_arquivo(caminho: Path, year: int) -> dict:
    bruto = caminho.read_bytes()
    try:
        texto, codificacao = bruto.decode("utf-8"), "utf-8"
    except UnicodeDecodeError:
        texto, codificacao = bruto.decode("latin-1"), "latin-1"
    linhas = texto.splitlines()
    idx = next(i for i, l in enumerate(linhas) if "PRECIPITA" in sem_acento(l))
    meta = [(l.split(";", 1) + [""])[:2] for l in linhas[:idx]]
    cabecalho = linhas[idx].split(";")
    dados = [l for l in linhas[idx + 1:] if l.strip()]
    m = NOME.fullmatch(caminho.name)
    campos_meta = {sem_acento(k).strip(): v.strip() for k, v in meta}
    registro = {
        "year": year, "arquivo": caminho.name, "station_code": m["station_code"], "codificacao": codificacao,
        "crlf": b"\r\n" in bruto, "tamanho_meta": idx, "rotulos_meta": [k for k, _ in meta],
        "colunas": cabecalho, "n_colunas": len(cabecalho), "linhas": len(dados),
        "esperadas": dias(m["ini"], m["fim"]) * 24,
        "cod_cabecalho": campos_meta.get("CODIGO (WMO):"),
        "lat": numero(campos_meta.get("LATITUDE:", "")), "lon": numero(campos_meta.get("LONGITUDE:", "")),
        "alt": numero(campos_meta.get("ALTITUDE:", "")),
    }
    datas, horas, chaves = Counter(), Counter(), Counter()
    ausentes = Counter()
    nao_numericos: Counter = Counter()
    ponto_decimal = 0
    desalinhadas = 0
    por_coluna: dict[int, Counter] = defaultdict(Counter)
    for linha in dados:
        campos = linha.split(";")
        if len(campos) != len(cabecalho):
            desalinhadas += 1
            continue
        datas[classe_data(campos[0])] += 1
        horas[classe_hora(campos[1])] += 1
        chaves[chave_normalizada(campos[0], campos[1])] += 1
        for i, v in enumerate(campos[2:-1], start=2):
            if v == "":
                tipo = "vazio"
            elif v == "-9999":
                tipo = "-9999"
            elif numero(v) is None:
                tipo = "texto"
                nao_numericos[v] += 1
            else:
                tipo = "numero"
                if "." in v:
                    ponto_decimal += 1
            por_coluna[i][tipo] += 1
            ausentes[tipo] += 1
    registro.update({
        "datas": dict(datas), "horas": dict(horas), "duplicadas": sum(c - 1 for c in chaves.values() if c > 1),
        "desalinhadas": desalinhadas, "celulas": dict(ausentes), "nao_numericos": dict(nao_numericos),
        "ponto_decimal": ponto_decimal,
        "por_coluna": {str(i): dict(c) for i, c in por_coluna.items()},
    })
    return registro


def resumo(registros: list[dict]) -> None:
    anos = sorted({r["year"] for r in registros})
    print(f"files: {len(registros)}, years: {anos[0]}-{anos[-1]}\n")

    print("1. TABLE (per year: encoding, CRLF, metadata lines, columns)")
    for a in anos:
        rs = [r for r in registros if r["year"] == a]
        print(f"  {a}: {dict(Counter(r['codificacao'] for r in rs))} crlf={sum(r['crlf'] for r in rs)}/{len(rs)} "
              f"meta={sorted({r['tamanho_meta'] for r in rs})} colunas={sorted({r['n_colunas'] for r in rs})}")

    print("\n2. SCHEMA (header signature: raw and without accents or case)")
    bruta: dict[tuple, set] = defaultdict(set)
    norm: dict[tuple, set] = defaultdict(set)
    for r in registros:
        bruta[tuple(r["colunas"])].add(r["year"])
        norm[tuple(sem_acento(c) for c in r["colunas"])].add(r["year"])
    print(f"  raw versions: {len(bruta)}; versions after removing accents and case: {len(norm)}")
    for i, (sig, an) in enumerate(sorted(bruta.items(), key=lambda kv: min(kv[1])), 1):
        print(f"  raw {i}: years {sorted(an)}")
    base = sorted(norm.items(), key=lambda kv: -len(kv[1]))[0][0]
    for sig, an in norm.items():
        if sig != base:
            dif = [(a, b) for a, b in zip(base, sig) if a != b]
            print(f"  normalised differs in {sorted(an)}: {dif[:4]}")
    print("  metadata labels per year:", {a: sorted({tuple(r['rotulos_meta'][:1] + r['rotulos_meta'][-1:]) for r in registros if r['year'] == a}) for a in anos[:1] + anos[-1:]})

    print("\n3. FORMAT per year (date / time / rows with a decimal point)")
    for a in anos:
        rs = [r for r in registros if r["year"] == a]
        d = sum((Counter(r["datas"]) for r in rs), Counter())
        h = sum((Counter(r["horas"]) for r in rs), Counter())
        print(f"  {a}: data {dict(d)} hora {dict(h)} ponto_decimal={sum(r['ponto_decimal'] for r in rs)}")

    print("\n4. MISSING per year (% of measure cells: empty / -9999 / text)")
    for a in anos:
        c = sum((Counter(r["celulas"]) for r in registros if r["year"] == a), Counter())
        t = sum(c.values())
        print(f"  {a}: vazio {100*c['vazio']/t:5.1f}%  -9999 {100*c['-9999']/t:5.1f}%  texto {100*c['texto']/t:4.2f}%  numero {100*c['numero']/t:5.1f}%")
    tokens = sum((Counter(r["nao_numericos"]) for r in registros), Counter())
    print("  most common non numeric tokens:", tokens.most_common(5))

    print("\n5. CHAVE (codigo + data/hora)")
    print(f"  rows duplicated by the normalised key: {sum(r['duplicadas'] for r in registros)}; misaligned rows: {sum(r['desalinhadas'] for r in registros)}")
    ruim = [(r["year"], r["station_code"], r["cod_cabecalho"]) for r in registros if r["station_code"] != r["cod_cabecalho"]]
    print(f"  header code different from the file name: {len(ruim)} {ruim[:5]}")

    print("\n6. COVERAGE (rows against the hours expected from the period in the name)")
    for a in anos:
        rs = [r for r in registros if r["year"] == a]
        falta = sum(max(r["esperadas"] - r["linhas"], 0) for r in rs)
        sobra = sum(max(r["linhas"] - r["esperadas"], 0) for r in rs)
        iguais = sum(r["linhas"] == r["esperadas"] for r in rs)
        print(f"  {a}: equal {iguais}/{len(rs)}, missing rows {falta}, extra rows {sobra}")

    print("\n7. STATION METADATA over the years")
    por_cod: dict[str, list[dict]] = defaultdict(list)
    for r in registros:
        por_cod[r["station_code"]].append(r)
    for campo in ("alt", "lat", "lon"):
        has_moved = []
        for station_code, rs in por_cod.items():
            vs = [r[campo] for r in rs if r[campo] is not None]
            if len(set(vs)) > 1:
                has_moved.append((station_code, max(vs) - min(vs)))
        print(f"  {campo}: {len(has_moved)} of {len(por_cod)} stations with more than one value; largest change {max((d for _, d in has_moved), default=0):.5f}")


def main() -> None:
    registros = []
    for pasta in sorted(MG_CSV_DIR.iterdir()):
        for arq in sorted(pasta.glob("*")):
            registros.append(ler_arquivo(arq, int(pasta.name)))
    SAIDA.write_text(json.dumps(registros, ensure_ascii=False), encoding="utf-8")
    resumo(registros)


if __name__ == "__main__":
    main()
