"""Falha induzida para testar tentativa e alerta de um job agendado: uma execução falha, a seguinte passa."""
from pathlib import Path

MARCA = Path("/Volumes/workspace/inmet/raw/falha_induzida")


def main() -> None:
    if MARCA.exists():
        MARCA.unlink()
        print("a execução anterior falhou e esta recuperou")
        return
    MARCA.touch()
    raise RuntimeError("falha induzida: a próxima execução passa")


if __name__ == "__main__":
    main()
