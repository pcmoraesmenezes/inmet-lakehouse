"""Reads the data contracts in contracts/<layer>.yaml and checks the structure of each one."""
from pathlib import Path

import yaml

FOLDER = Path(__file__).resolve().parent.parent / "contracts"
LAYERS = ("bronze", "silver", "gold")
TYPES = {"string", "int", "bigint", "double", "date", "timestamp", "boolean"}


def carregar(camada: str) -> dict[str, dict]:
    """Tables of the layer, by their full catalog name."""
    return yaml.safe_load((FOLDER / f"{camada}.yaml").read_text(encoding="utf-8"))["tabelas"]


def problemas(tabela: str, contrato: dict) -> list[str]:
    erros = [f"{tabela}: column without {campo}: {coluna}" for coluna in contrato["colunas"]
             for campo in ("name", "tipo", "nulo") if campo not in coluna]
    colunas = {c["name"]: c for c in contrato["colunas"] if "name" in c}
    if len(colunas) != len(contrato["colunas"]):
        erros.append(f"{tabela}: coluna repetida")
    erros += [f"{tabela}.{name}: tipo {c.get('tipo')} desconhecido" for name, c in colunas.items() if c.get("tipo") not in TYPES]
    for name in contrato.get("chave", []) + ([contrato["particao"]] if "particao" in contrato else []):
        if name not in colunas:
            erros.append(f"{tabela}: {name} is in the key or partition but not in the columns")
        elif colunas[name].get("nulo"):
            erros.append(f"{tabela}.{name}: is in the key or partition and accepts null")
    if contrato.get("frescor") == "anos_do_manifesto" and "year" not in colunas:
        erros.append(f"{tabela}: freshness by manifest requires the year column")
    return erros
