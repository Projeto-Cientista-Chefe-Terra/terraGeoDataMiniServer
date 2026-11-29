"""Gera datasets/malha_fundiaria_ceara.csv a partir de uma exportação da GeoAPI do IDACE em CSV.

Aceita os dois formatos de exportação, separados por ";":

- o da consulta do webservice (consulta-webservice-geoapi-proposta-v4.sql), que traz a
  poligonal do lote em geometry_31984 (por exemplo, geoapi_26112026_2.csv);
- o da planilha sem poligonal (por exemplo, geoapi_24112026.csv): nesse caso a poligonal e
  as datas do lote vêm da malha anterior, pelo lote_id.

O script grava só as colunas que o importer_all.py carrega no Postgres:

- município normalizado, região administrativa e módulo fiscal (de
  regioes_municipios_modulos_fiscais_ceara.csv) e as marcas de quilombo, indígena e
  assentamento, com as funções do importer_from_geoapi.py;
- área em hectares, centroide e a geometria em WGS 84 (coluna geometry, a que o /geojson
  usa) calculados da poligonal, e a categoria pelo módulo fiscal, com a regra do
  dashboard (modules/classificacao.py);
- nome de pessoa física trocado por "PESSOA FISICA 000123": o mesmo CPF dá sempre o mesmo
  código, o que agrupa os lotes de cada proprietário no Gini sem juntar homônimos; sem CPF
  válido (e na planilha, que não traz CPF), vale o nome normalizado. Nome de pessoa jurídica
  ou de ente público fica como está, pela regra de data_service/privacidade.py;
- pessoa_id vazio; CPF, CNPJ e telefone fora (o CPF só escolhe o código); CPFs apagados do
  texto livre (imóvel e ponto de referência).

Lotes sem poligonal vão para para_averiguacao/, fora do CSV, como no importer_from_geoapi.py,
assim como os lotes da malha anterior que não estão na exportação. A correspondência entre
CPFs, nomes e códigos não é gravada. A malha anterior é renomeada para malha_fundiaria_ceara.csv.old;
se esse arquivo já existir, ele é a malha anterior e só o CSV novo é regravado.

Uso, na pasta do miniserver:

    python scripts/converter_csv_geoapi.py CAMINHO/geoapi_DDMMAAAA.csv
"""
import argparse
import csv
import re
import sys
import types
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import shapely
from pyproj import Transformer

RAIZ = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RAIZ))
# data_service.privacidade lê config.settings, que exige o .env. As funções usadas aqui
# não dependem das configurações, então um config vazio basta fora do miniserver.
sys.modules.setdefault("config", types.SimpleNamespace(settings=types.SimpleNamespace(PSEUDONIMIZACAO_SECRET="", JWT_SECRET="")))
from data_service import privacidade  # noqa: E402
from importer_from_geoapi import normalizar_nome_municipio, verificar_padrao  # noqa: E402

ARQUIVO_MALHA = "malha_fundiaria_ceara.csv"
ARQUIVO_REGIOES = "regioes_municipios_modulos_fiscais_ceara.csv"
SUFIXO_ANTERIOR = ".old"
SRID_UTM = 31984  # SIRGAS 2000 / UTM 24S, o da coluna geometry_31984
SRID_WGS84 = 4326

# Mesma ordem da malha anterior; são as colunas que import_malha_fundiaria() exige.
COLUNAS_MALHA = [
    "lote_id", "pessoa_id", "nome_municipio", "nome_proprietario", "imovel", "nome_distrito",
    "codigo_distrito", "ponto_de_referencia", "data_criacao_lote", "codigo_municipio",
    "geometry_31984", "centroide", "data_modificacao_lote", "situacao_juridica", "numero_incra",
    "numero_titulo", "numero_lote", "nome_municipio_original", "regiao_administrativa",
    "modulo_fiscal", "area", "categoria", "geometry", "ehquilombo", "ehindigena", "ehassentamento",
]
# Colunas que entram de cada formato, com o nome que têm na malha. O CPF entra só para dar o
# pseudônimo e não chega à malha (não está em COLUNAS_MALHA). O resto (CNPJ, telefone,
# títulos, medidas do cadastro) fica de fora.
COLUNAS_CONSULTA = {
    "lote_id": "lote_id", "numero_lote": "numero_lote", "codigo_municipio": "codigo_municipio",
    "nome_municipio_original": "municipio_geoapi", "imovel": "imovel", "nome_proprietario": "nome_proprietario",
    "situacao_juridica": "situacao_juridica", "numero_incra": "numero_incra",
    "data_criacao_lote": "data_criacao_lote", "data_modificacao_lote": "data_modificacao_lote",
    "codigo_distrito": "codigo_distrito", "nome_distrito": "nome_distrito",
    "ponto_de_referencia": "ponto_de_referencia", "numero_titulo": "numero_titulo", "geometry_31984": "geometry_31984",
    "cpf_proprietario": "cpf_proprietario",
}
COLUNAS_PLANILHA = {
    "lote_id": "lote_id", "proprietario": "nome_proprietario", "imovel": "imovel",
    "codigo_distrito": "codigo_distrito", "municipio_id": "codigo_municipio",
    "nome_distrito": "nome_distrito", "ponto_de_referencia": "ponto_de_referencia",
    "situacao_juridica": "situacao_juridica", "numero_incra": "numero_incra",
    "numero_lote": "numero_lote", "nome_municipio": "municipio_geoapi", "numero_titulo": "numero_titulo",
}
# Chave do lote, como no SIGA do IDACE: o lote_id dentro do município. (A poligonal se liga
# ao lote por município e número, mas essa ligação a consulta do IDACE já faz.)
CHAVE_LOTE = ["lote_id", "codigo_municipio"]
# O que a planilha não traz e vem da malha anterior.
COLUNAS_DO_LOTE = CHAVE_LOTE + ["geometry_31984", "data_criacao_lote", "data_modificacao_lote"]

PADROES = {"ehquilombo": [r"quilomb"], "ehindigena": [r"indígen", r"indigen"], "ehassentamento": [r"assenta"]}
# CPF formatado ou 11 dígitos seguidos (CPF ou celular com DDD). INCRA tem 13 e não casa.
CPF = re.compile(r"\d{3}\.\d{3}\.\d{3}-\d{2}|(?<!\d)\d{11}(?!\d)")
TEXTO_CPF = "[CPF OMITIDO]"
PREFIXO_PSEUDONIMO = "PESSOA FISICA"

CATEGORIAS = ["Pequena Propriedade < 1 MF", "Pequena Propriedade", "Média Propriedade", "Grande Propriedade"]
SEM_CLASSIFICACAO = "Sem Classificação"


def categoria(area: pd.Series, modulo_fiscal: pd.Series) -> np.ndarray:
    """Categoria pela área em módulos fiscais, com a regra do dashboard (modules/classificacao.py)."""
    area = area.to_numpy(dtype=float)
    modulo_fiscal = modulo_fiscal.to_numpy(dtype=float)
    condicoes = [area < modulo_fiscal, area <= 4 * modulo_fiscal, area <= 15 * modulo_fiscal, area > 15 * modulo_fiscal]
    return np.select(condicoes, CATEGORIAS, default=SEM_CLASSIFICACAO)


def nome_original(nome_municipio: str) -> str:
    """'jijoca_de_jericoacoara' -> 'Jijoca_De_Jericoacoara', o formato da malha anterior."""
    return "_".join(parte.capitalize() for parte in nome_municipio.split("_"))


def para_wgs84(geometrias: np.ndarray) -> np.ndarray:
    projetar = Transformer.from_crs(SRID_UTM, SRID_WGS84, always_xy=True).transform
    return shapely.transform(geometrias, lambda xy: np.column_stack(projetar(xy[:, 0], xy[:, 1])))


def normalizar_data(valores: pd.Series) -> pd.Series:
    """Datas no formato que o importer_all.py lê ('AAAA-MM-DD HH:MM:SS'); vazio continua vazio."""
    datas = pd.to_datetime(valores.replace("", None), errors="coerce", format="ISO8601")
    return datas.dt.strftime("%Y-%m-%d %H:%M:%S").fillna("")


def cpf_valido(texto: str) -> str:
    """Os 11 dígitos do CPF, ou "" se não houver um CPF válido (dígitos verificadores incluídos).

    CPF guardado como número perde os zeros à esquerda; com 9 ou 10 dígitos, eles voltam.
    """
    digitos = re.sub(r"\D", "", texto or "")
    if len(digitos) in (9, 10):
        digitos = digitos.zfill(11)
    if len(digitos) != 11 or digitos == digitos[0] * 11:
        return ""
    for posicao in (9, 10):
        soma = sum(int(digitos[i]) * (posicao + 1 - i) for i in range(posicao))
        if soma * 10 % 11 % 10 != int(digitos[posicao]):
            return ""
    return digitos


class Pseudonimos:
    """Troca o nome de pessoa física por um código.

    O mesmo CPF dá o mesmo código, mesmo com grafias diferentes do nome, e homônimos com
    CPFs diferentes recebem códigos diferentes. Sem CPF válido, vale o nome normalizado.
    """

    def __init__(self):
        self.codigos = {}
        self.pessoas_juridicas = set()

    def __call__(self, nome: str, cpf: str = "") -> str:
        if not nome.strip():
            return ""
        if privacidade.eh_pessoa_juridica(nome):
            self.pessoas_juridicas.add(privacidade.normalizar_nome(nome))
            return nome.strip()
        cpf = cpf_valido(cpf)
        chave = ("cpf", cpf) if cpf else ("nome", privacidade.normalizar_nome(nome))
        if chave not in self.codigos:
            codigo = f"{PREFIXO_PSEUDONIMO} {len(self.codigos) + 1:06d}"
            # Garantia: a API trata o código como trataria o nome, como pessoa física.
            if privacidade.eh_pessoa_juridica(codigo):
                raise RuntimeError(f"O pseudônimo {codigo!r} seria classificado como pessoa jurídica.")
            self.codigos[chave] = codigo
        return self.codigos[chave]


def apagar_cpf(texto: str) -> str:
    return CPF.sub(TEXTO_CPF, texto)


def converter(geoapi: pd.DataFrame, anterior: pd.DataFrame, regioes: pd.DataFrame) -> dict:
    """Monta a malha nova. Todas as tabelas chegam com dtype=str e vazio em vez de NaN.

    Devolve a malha (colunas de COLUNAS_MALHA), os lotes sem poligonal, os lotes que só
    estão na malha anterior e um resumo.
    """
    com_poligonal = "geometry_31984" in geoapi.columns
    colunas = COLUNAS_CONSULTA if com_poligonal else COLUNAS_PLANILHA
    faltando = set(colunas) - set(geoapi.columns)
    if faltando:
        raise ValueError(f"A exportação não tem as colunas {sorted(faltando)}. O formato mudou; revise este script.")
    malha = geoapi[list(colunas)].rename(columns=colunas)
    malha = malha.apply(lambda coluna: coluna.str.strip())
    if malha.duplicated(CHAVE_LOTE).any():
        raise ValueError("A exportação tem lote repetido (mesmo lote_id no mesmo município).")
    # O importer_all.py tem índice único só em lote_id: o mesmo lote_id em dois municípios
    # faria um lote sobrescrever o outro no Postgres.
    if malha["lote_id"].duplicated().any():
        raise ValueError("A exportação tem o mesmo lote_id em mais de um município; o importer_all.py não aceita.")

    malha["nome_municipio"] = malha["municipio_geoapi"].map(normalizar_nome_municipio)
    regioes = regioes.assign(nome_municipio=regioes["nome_municipio"].str.strip())
    sem_regiao = sorted(set(malha["nome_municipio"]) - set(regioes["nome_municipio"]))
    if sem_regiao:
        raise ValueError(f"Municípios fora de {ARQUIVO_REGIOES}: {', '.join(sem_regiao)}")
    malha = malha.merge(regioes[["nome_municipio", "regiao_administrativa", "modulo_fiscal"]], on="nome_municipio", how="left")
    malha["modulo_fiscal"] = malha["modulo_fiscal"].astype(float).astype(int).astype(str)
    malha["nome_municipio_original"] = malha["nome_municipio"].map(nome_original)

    # As marcas usam o nome verdadeiro, antes do pseudônimo.
    for coluna, padroes in PADROES.items():
        marcado = [verificar_padrao(p, padroes) or verificar_padrao(i, padroes)
                   for p, i in zip(malha["nome_proprietario"], malha["imovel"])]
        malha[coluna] = np.where(marcado, "t", "f")

    pseudonimos = Pseudonimos()
    cpf_do_lote = malha["cpf_proprietario"] if "cpf_proprietario" in malha.columns else [""] * len(malha)
    malha["nome_proprietario"] = [pseudonimos(nome, cpf) for nome, cpf in zip(malha["nome_proprietario"], cpf_do_lote)]
    malha["pessoa_id"] = ""
    cpfs = 0
    for coluna in ("imovel", "ponto_de_referencia"):
        cpfs += int(malha[coluna].str.contains(CPF).sum())
        malha[coluna] = malha[coluna].map(apagar_cpf)

    if not com_poligonal:
        malha = malha.merge(anterior[COLUNAS_DO_LOTE], on=CHAVE_LOTE, how="left")
        malha[COLUNAS_DO_LOTE] = malha[COLUNAS_DO_LOTE].fillna("")
    for coluna in ("data_criacao_lote", "data_modificacao_lote"):
        malha[coluna] = normalizar_data(malha[coluna])

    # Poligonal presente e não vazia (a consulta pode devolver um multipolígono sem pontos).
    geometrias = np.full(len(malha), None, dtype=object)
    preenchida = malha["geometry_31984"].ne("").to_numpy()
    geometrias[preenchida] = shapely.from_wkb(malha.loc[preenchida, "geometry_31984"].to_numpy())
    tem_poligonal = preenchida.copy()
    tem_poligonal[preenchida] = ~shapely.is_empty(geometrias[preenchida])
    poligonais = geometrias[tem_poligonal]

    area = pd.Series(np.nan, index=malha.index)
    area[tem_poligonal] = shapely.area(poligonais) / 10_000  # m² (UTM 24S) para hectares
    malha["area"] = area.map(lambda valor: "" if pd.isna(valor) else repr(float(valor)))
    malha["categoria"] = np.where(tem_poligonal, categoria(area, malha["modulo_fiscal"]), "")
    centroides = shapely.centroid(poligonais)
    malha["centroide"] = ""
    malha.loc[tem_poligonal, "centroide"] = [f"POINT({x!r} {y!r})" for x, y in zip(shapely.get_x(centroides).tolist(), shapely.get_y(centroides).tolist())]
    malha["geometry"] = ""
    malha.loc[tem_poligonal, "geometry"] = shapely.to_wkb(
        shapely.set_srid(para_wgs84(poligonais), SRID_WGS84), hex=True, include_srid=True)

    motivo = "Lote sem poligonal na exportação" if com_poligonal else "Lote sem poligonal na malha anterior"
    sem_geometria = malha.loc[~tem_poligonal, COLUNAS_MALHA].assign(motivo=motivo)
    malha = malha.loc[tem_poligonal, COLUNAS_MALHA]
    exportados = pd.MultiIndex.from_frame(pd.concat([malha[CHAVE_LOTE], sem_geometria[CHAVE_LOTE]]))
    ausente = ~pd.MultiIndex.from_frame(anterior[CHAVE_LOTE]).isin(exportados)
    ausentes = anterior.loc[ausente, ["lote_id", "nome_municipio", "codigo_municipio", "numero_lote", "situacao_juridica"]]
    ausentes = ausentes.assign(motivo="Lote da malha anterior (lote_id e município) ausente na exportação da GeoAPI")

    resumo = {
        "formato da exportação": "consulta com poligonal" if com_poligonal else "planilha sem poligonal",
        "lotes na exportação": len(geoapi),
        "lotes no CSV novo": len(malha),
        "lotes sem poligonal (para averiguação)": len(sem_geometria),
        "lotes só na malha anterior (para averiguação)": len(ausentes),
        "municípios no CSV novo": malha["nome_municipio"].nunique(),
        "municípios sem nenhum lote com poligonal": ", ".join(sorted(set(sem_geometria["nome_municipio"]) - set(malha["nome_municipio"]))) or "nenhum",
        "pessoas físicas com pseudônimo": len(pseudonimos.codigos),
        "pseudônimos dados pelo CPF": sum(tipo == "cpf" for tipo, _ in pseudonimos.codigos),
        "pseudônimos dados pelo nome (sem CPF válido)": sum(tipo == "nome" for tipo, _ in pseudonimos.codigos),
        "pessoas jurídicas e entes públicos mantidos": len(pseudonimos.pessoas_juridicas),
        "CPFs apagados do texto livre": cpfs,
    }
    return {"malha": malha, "sem_geometria": sem_geometria, "ausentes": ausentes, "resumo": resumo}


def ler_csv(caminho: Path, **opcoes) -> pd.DataFrame:
    return pd.read_csv(caminho, dtype=str, keep_default_na=False, encoding="utf-8-sig", **opcoes)


def gravar_csv(tabela: pd.DataFrame, caminho: Path) -> None:
    tabela.to_csv(caminho, index=False, encoding="utf-8", lineterminator="\n", quoting=csv.QUOTE_MINIMAL)


def main():
    parser = argparse.ArgumentParser(description="Gera a malha fundiária a partir de uma exportação CSV da GeoAPI.")
    parser.add_argument("exportacao", type=Path, help="CSV da GeoAPI, separado por ';'")
    parser.add_argument("--datasets", type=Path, default=RAIZ / "datasets", help="pasta da malha e das regiões")
    parser.add_argument("--averiguacao", type=Path, default=RAIZ / "para_averiguacao", help="pasta dos lotes deixados de fora")
    argumentos = parser.parse_args()

    datasets = argumentos.datasets.resolve()
    destino = datasets / ARQUIVO_MALHA
    guardada = datasets / (ARQUIVO_MALHA + SUFIXO_ANTERIOR)
    anterior = guardada if guardada.exists() else destino
    if not anterior.exists():
        sys.exit(f"Não encontrei a malha anterior ({destino} ou {guardada}).")

    print(f"Exportação: {argumentos.exportacao}\nMalha anterior: {anterior}")
    resultado = converter(
        ler_csv(argumentos.exportacao, sep=";"),
        ler_csv(anterior, usecols=COLUNAS_DO_LOTE + ["nome_municipio", "numero_lote", "situacao_juridica"]),
        ler_csv(datasets / ARQUIVO_REGIOES),
    )

    temporario = datasets / (ARQUIVO_MALHA + ".novo")
    gravar_csv(resultado["malha"], temporario)
    if anterior == destino:
        destino.rename(guardada)
        print(f"Malha anterior renomeada para {guardada.name}")
    temporario.replace(destino)
    print(f"Malha nova: {destino}")

    argumentos.averiguacao.mkdir(parents=True, exist_ok=True)
    hoje = date.today().strftime("%d%m%Y")
    for chave, nome in (("sem_geometria", "lotes_sem_poligonal"), ("ausentes", "lotes_ausentes_na_geoapi")):
        if not resultado[chave].empty:
            caminho = argumentos.averiguacao / f"{nome}_{hoje}.csv"
            gravar_csv(resultado[chave], caminho)
            print(f"{len(resultado[chave])} lotes em {caminho}")

    print("\nResumo:")
    for nome, valor in resultado["resumo"].items():
        print(f"- {nome}: {valor}")


if __name__ == "__main__":
    main()
