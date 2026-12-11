"""Baixa do ONS o corte de geração eólica e solar, um arquivo por mês, registrando cada um no manifesto.

Arquivo que não mudou na origem desde o último download é pulado, então rodar de novo retoma o que faltou.
"""
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent if "__file__" in globals() else Path.cwd()
sys.path.insert(0, str(RAIZ))

from ingest.origem import baixados, baixar_se_mudou

RAW = Path("/Volumes/workspace/inmet/raw/ons_corte")
MANIFESTO = RAW / "manifest.jsonl"
PORTAL = "https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/"
# O primeiro mês é o primeiro que o ONS publica de cada fonte.
FONTES = {
    "eolica": ("restricao_coff_eolica_tm/RESTRICAO_COFF_EOLICA", (2021, 10)),
    "solar": ("restricao_coff_fotovoltaica_tm/RESTRICAO_COFF_FOTOVOLTAICA", (2024, 4)),
}
# Acompanha o fim da geração por usina já carregada.
ULTIMO_MES = (2024, 12)


def arquivos() -> list[tuple[str, int, str]]:
    return [(fonte, ano, f"{PORTAL}{base}_{ano}_{mes:02d}.parquet")
            for fonte, (base, primeiro) in FONTES.items()
            for ano in range(primeiro[0], ULTIMO_MES[0] + 1)
            for mes in range(1, 13)
            if primeiro <= (ano, mes) <= ULTIMO_MES]


def main() -> None:
    RAW.mkdir(parents=True, exist_ok=True)
    ja = baixados(MANIFESTO)
    total = sum(baixar_se_mudou(url, RAW, MANIFESTO, ja, {"fonte": fonte, "ano": ano}) for fonte, ano, url in arquivos())
    print(f"baixados nesta execução: {total / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
