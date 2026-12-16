"""Estraga de propósito uma cópia de arquivos reais, uma falha por vez. Recebe e devolve {nome: conteúdo}."""

# Posição de cada medida na linha de dado.
TEMPERATURA, VENTO = 7, 18


def _linhas(conteudo: bytes) -> list[bytes]:
    return conteudo.splitlines()


def _juntar(linhas: list[bytes]) -> bytes:
    return b"\r\n".join(linhas) + b"\r\n"


def _no_primeiro(arquivos: dict, mudar) -> dict:
    nome = sorted(arquivos)[0]
    return {**arquivos, nome: _juntar(mudar(_linhas(arquivos[nome])))}


def _linha_medida(linhas: list[bytes]) -> int:
    return next(i for i, l in enumerate(linhas[9:], 9) if all(l.split(b";")[c] for c in (TEMPERATURA, VENTO)))


def coluna_nova(arquivos: dict) -> dict:
    return _no_primeiro(arquivos, lambda ls: ls[:8] + [ls[8] + b"INSOLACAO (H);"] + [l + b"1;" for l in ls[9:]])


def linha_duplicada(arquivos: dict) -> dict:
    def mudar(ls):
        i = _linha_medida(ls)
        return ls[:i + 1] + ls[i:]
    return _no_primeiro(arquivos, mudar)


def altitude_alterada(arquivos: dict) -> dict:
    def mudar(ls):
        return [b"ALTITUDE:;9999" if l.startswith(b"ALTITUDE") else l for l in ls]
    return _no_primeiro(arquivos, mudar)


def unidade_trocada(arquivos: dict) -> dict:
    """Vento em km/h com o cabeçalho ainda dizendo m/s, em todos os arquivos."""
    def converter(linha: bytes) -> bytes:
        campos = linha.split(b";")
        if campos[VENTO] not in (b"", b"-9999"):
            campos[VENTO] = f"{float(campos[VENTO].replace(b',', b'.')) * 3.6:.1f}".replace(".", ",").encode()
        return b";".join(campos)
    return {nome: _juntar(_linhas(c)[:9] + [converter(l) for l in _linhas(c)[9:]]) for nome, c in arquivos.items()}


def data_em_formato_novo(arquivos: dict) -> dict:
    def inverter(linha: bytes) -> bytes:
        data, resto = linha.split(b";", 1)
        return b"/".join(reversed(data.replace(b"-", b"/").split(b"/"))) + b";" + resto
    return _no_primeiro(arquivos, lambda ls: ls[:9] + [inverter(l) for l in ls[9:]])


def arquivo_cortado(arquivos: dict) -> dict:
    nome = sorted(arquivos)[0]
    return {**arquivos, nome: arquivos[nome][:len(arquivos[nome]) * 6 // 10]}


def estacao_com_outro_nome(arquivos: dict) -> dict:
    nome = sorted(arquivos)[0]
    cod = nome.split("_")[3]
    return {**arquivos, nome.replace(cod, "A999"): arquivos[nome]}


def valor_fora_de_faixa(arquivos: dict) -> dict:
    def mudar(ls):
        i = _linha_medida(ls)
        campos = ls[i].split(b";")
        campos[TEMPERATURA] = b"999"
        return ls[:i] + [b";".join(campos)] + ls[i + 1:]
    return _no_primeiro(arquivos, mudar)


# As que barram o ano vêm antes; a última é a única que tira uma linha da ouro.
FALHAS = [coluna_nova, altitude_alterada, unidade_trocada, data_em_formato_novo, arquivo_cortado,
          estacao_com_outro_nome, linha_duplicada, valor_fora_de_faixa]
