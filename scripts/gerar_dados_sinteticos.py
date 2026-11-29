"""Gera CSVs sintéticos no formato que o importer_all.py carrega, sem nenhum dado pessoal.

Os CSVs reais da malha fundiária trazem nomes de pessoas físicas e ficam só com a
coordenação. Com estes, qualquer máquina (de desenvolvimento, de agente ou de CI)
sobe o banco, o miniserver e o dashboard.

Entradas, em --origem (datasets/ por padrão), dados públicos versionados no git:
municipios_ceara.csv (limites do IBGE), regioes_municipios_modulos_fiscais_ceara.csv
(região administrativa e módulo fiscal) e assentamentos_ceara.csv (INCRA).

Saídas, em --saida:

- malha_fundiaria_ceara.csv: lotes fictícios dentro dos limites reais de cada
  município, enfileirados dos dois lados de estradas fictícias, sem sobreposição.
  Categoria, situação jurídica, campos vazios e lotes por proprietário seguem as
  proporções da malha real de 2025, com uma exceção: pessoas jurídicas são cerca de
  3% dos proprietários (na real, 0,2%), para o painel ter nomes para mostrar.
  Todo nome diz que é fictício: "PESSOA FICTICIA 000123", "SITIO FICTICIO 000045".
- reservatorios_ceara.csv: açudes fictícios; nenhum lote fica por cima deles.
- cópias dos três CSVs de entrada, para a pasta servir sozinha ao importer_all.py.

A mesma --semente gera sempre os mesmos arquivos. Uso, na pasta do miniserver:

    python scripts/gerar_dados_sinteticos.py --saida datasets_sinteticos
    DATASETS_DIR=datasets_sinteticos python importer_all.py
"""
import argparse
import csv
import math
import random
import shutil
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import shapely
from pyproj import Transformer
from shapely.geometry import MultiPolygon, Polygon

RAIZ = Path(__file__).resolve().parent.parent

ARQUIVO_MUNICIPIOS = "municipios_ceara.csv"
ARQUIVO_REGIOES = "regioes_municipios_modulos_fiscais_ceara.csv"
ARQUIVO_ASSENTAMENTOS = "assentamentos_ceara.csv"
ARQUIVO_MALHA = "malha_fundiaria_ceara.csv"
ARQUIVO_RESERVATORIOS = "reservatorios_ceara.csv"
ARQUIVO_MARCA = "LEIA-ME.txt"

# Mesma ordem dos CSVs reais.
COLUNAS_MALHA = [
    "lote_id", "pessoa_id", "nome_municipio", "nome_proprietario", "imovel", "nome_distrito",
    "codigo_distrito", "ponto_de_referencia", "data_criacao_lote", "codigo_municipio",
    "geometry_31984", "centroide", "data_modificacao_lote", "situacao_juridica", "numero_incra",
    "numero_titulo", "numero_lote", "nome_municipio_original", "regiao_administrativa",
    "modulo_fiscal", "area", "categoria", "geometry", "ehquilombo", "ehindigena", "ehassentamento",
]
COLUNAS_RESERVATORIOS = [
    "wkt_geom", "id_sagreh", "nome", "proprietario", "gerencia", "reg_hidrog", "ini_monito",
    "ano_constr", "ri", "o_barrad", "ac_jusante", "id_ac_jus", "area_ha", "capacid_m3",
    "cot_vert_m", "lg_vert_m", "cot_td_m", "tipo_verte", "x", "y", "nome_municipio_original",
    "nome_municipio", "geometry",
]

SRID_SIRGAS = 4674  # dos limites municipais
SRID_UTM = 31984  # SIRGAS 2000 / UTM 24S, o da coluna geometry_31984
SRID_WGS84 = 4326

# Faixas de tamanho: peso na malha real e razão área/módulo fiscal sorteada em escala log.
FAIXAS = [
    (0.840, 0.01, 1.0),
    (0.127, 1.0, 4.0),
    (0.028, 4.0, 15.0),
    (0.005, 15.0, 80.0),
]
SITUACOES = [
    ("Posse por Simples Ocupação", 0.748),
    ("Área Registrada (Domínio)", 0.185),
    ("Indefinido", 0.052),
    ("Posse a Justo Título", 0.015),
]
# Modelo do nome de cada proprietário novo; {n} é o número sequencial.
PROPRIETARIOS = [
    ("PESSOA FICTICIA {n}", 0.955),
    ("ESPOLIO DE PESSOA FICTICIA {n}", 0.010),
    ("PESSOA FICTICIA {n} ME", 0.005),
    ("ASSOCIACAO FICTICIA {n}", 0.010),
    ("AGROPECUARIA FICTICIA {n} LTDA", 0.006),
    ("EMPRESA FICTICIA {n} S/A", 0.004),
    ("PREFEITURA FICTICIA {n}", 0.004),
    ("COOPERATIVA FICTICIA {n}", 0.003),
    ("PAROQUIA FICTICIA {n}", 0.003),
]
IMOVEIS_PEQUENOS = [("SITIO FICTICIO", 0.88), ("FAZENDA FICTICIA", 0.06), ("TERRENO FICTICIO", 0.03),
                    ("CHACARA FICTICIA", 0.015), ("RANCHO FICTICIO", 0.015)]
IMOVEIS_GRANDES = [("FAZENDA FICTICIA", 0.75), ("SITIO FICTICIO", 0.25)]
REFERENCIAS = [
    "PROXIMO AO ACUDE", "MARGEM DA ESTRADA VICINAL", "PROXIMO A ESCOLA", "PROXIMO A CAPELA",
    "MARGEM DO RIACHO", "SAIDA PARA A SEDE", "PROXIMO AO POCO PROFUNDO", "PROXIMO A CASA DE FARINHA",
]
SEM_PROPRIETARIO = 0.092  # nome e pessoa_id vazios
REPETE_PROPRIETARIO = 0.35  # chance de o lote ser de alguém que já tem lote no município
COM_NUMERO_INCRA = 0.72
COM_DATA = 0.18
INICIO_DATAS = datetime(2015, 6, 12, tzinfo=timezone.utc)
FIM_DATAS = datetime(2025, 8, 6, tzinfo=timezone.utc)

# Reservatórios: os valores de proprietário, gerência e região hidrográfica são os da base real.
DONOS_RESERVATORIO = [("Estado", 0.45), ("DNOCS", 0.30), ("Prefeitura", 0.15), ("Particular", 0.10)]
GERENCIAS = ["Sobral", "Iguatu", "Fortaleza", "Limoeiro do Norte", "Quixeramobim", "Crato",
             "Pentecoste", "Crateús", "Itapipoca", "São Benedito"]
REGIOES_HIDROGRAFICAS = ["Alto Jaguaribe", "Metropolitana", "Banabuiú", "Acaraú", "Salgado",
                         "Médio Jaguaribe", "Curu", "Coreaú", "Litoral", "Sertões de Crateús",
                         "Serra da Ibiapaba", "Baixo Jaguaribe"]
VERTEDOUROS = ["Canal escavado em rocha", "Vertedouro de soleira livre", "Muro vertedouro em concreto"]

LARGURA_ESTRADA = 8.0  # metros entre as duas fileiras de lotes
TENTATIVAS_POR_LOTE = 4  # estradas sorteadas por lote pedido, antes de desistir do município

LEIA_ME = """Dados sintéticos do terraGeoDataMiniServer, gerados por
scripts/gerar_dados_sinteticos.py com a semente {semente}.

A malha fundiária e os reservatórios são fictícios: lotes, nomes e números foram
sorteados. Os limites municipais, as regiões, os módulos fiscais e os assentamentos
são os dados públicos de datasets/. Carregue com:

    DATASETS_DIR={saida} python importer_all.py

Este script só escreve numa pasta vazia ou numa que ele mesmo criou (com este arquivo).
"""


def _sortear(aleatorio: random.Random, opcoes: list[tuple]) -> object:
    """Escolhe o primeiro elemento de uma das tuplas (valor, peso)."""
    valores, pesos = zip(*opcoes)
    return aleatorio.choices(valores, weights=pesos)[0]


def categoria(area: float, modulo_fiscal: float) -> str:
    """Categoria pela área em módulos fiscais, com a regra do dashboard (modules/classificacao.py)."""
    if area < modulo_fiscal:
        return "Pequena Propriedade < 1 MF"
    if area <= 4 * modulo_fiscal:
        return "Pequena Propriedade"
    if area <= 15 * modulo_fiscal:
        return "Média Propriedade"
    return "Grande Propriedade"


def _nome_original(nome_municipio: str) -> str:
    """'sao_goncalo_do_amarante' -> 'Sao_Goncalo_Do_Amarante', como na malha real."""
    return "_".join(parte.capitalize() for parte in nome_municipio.split("_"))


def _nome_por_extenso(nome_municipio: str) -> str:
    """'antonina_do_norte' -> 'Antonina do Norte', como nos reservatórios reais."""
    conectivos = {"da", "das", "de", "do", "dos"}
    return " ".join(p if p in conectivos else p.capitalize() for p in nome_municipio.split("_"))


def _transformador(origem: int, destino: int):
    projetar = Transformer.from_crs(origem, destino, always_xy=True).transform

    def transformar(geometria):
        return shapely.transform(geometria, lambda xy: np.column_stack(projetar(xy[:, 0], xy[:, 1])))

    return transformar


def _ewkb(geometria, srid: int) -> str:
    return shapely.to_wkb(shapely.set_srid(geometria, srid), hex=True, include_srid=True)


def ler_municipios(origem: Path, filtro: set[str] | None = None) -> list[dict]:
    """Municípios com região, módulo fiscal e limite em UTM (metros), em ordem alfabética."""
    csv.field_size_limit(sys.maxsize)
    with open(origem / ARQUIVO_REGIOES, encoding="utf-8") as arquivo:
        regioes = {linha["nome_municipio"]: linha for linha in csv.DictReader(arquivo)}
    para_utm = _transformador(SRID_SIRGAS, SRID_UTM)
    municipios = []
    with open(origem / ARQUIVO_MUNICIPIOS, encoding="utf-8-sig", newline="") as arquivo:
        for linha in csv.DictReader(arquivo):
            nome = linha["nm_mun"]
            if nome not in regioes or (filtro and nome not in filtro):
                continue
            limite = para_utm(shapely.from_wkb(bytes.fromhex(linha["geometry"])))
            shapely.prepare(limite)  # acelera os testes de "cabe no município"
            municipios.append({
                "nome": nome,
                "codigo": linha["cd_mun"],
                "regiao": regioes[nome]["regiao_administrativa"],
                "modulo_fiscal": int(float(regioes[nome]["modulo_fiscal"])),
                "area_km2": float(linha["area_km2"]),
                "limite": limite,
            })
    if filtro and len(municipios) != len(filtro):
        faltam = sorted(filtro - {m["nome"] for m in municipios})
        raise ValueError(f"Municípios não encontrados em {origem}: {', '.join(faltam)}")
    return sorted(municipios, key=lambda m: m["nome"])


def _ponto_dentro(limite, aleatorio: random.Random) -> tuple[float, float]:
    xmin, ymin, xmax, ymax = limite.bounds
    while True:
        x, y = aleatorio.uniform(xmin, xmax), aleatorio.uniform(ymin, ymax)
        if shapely.contains_xy(limite, x, y):
            return x, y


def _area_sorteada(modulo_fiscal: int, pesos: list[float], aleatorio: random.Random) -> float:
    """Área-alvo do lote, em m²."""
    _, menor, maior = aleatorio.choices(FAIXAS, weights=pesos)[0]
    razao = math.exp(aleatorio.uniform(math.log(menor), math.log(maior)))
    return razao * modulo_fiscal * 10_000


def _lote_local(inicio: float, area: float, lado: int, aleatorio: random.Random) -> tuple[Polygon, float]:
    """Lote com a frente na estrada (eixo x) e o fundo irregular, em coordenadas locais.

    Lotes vizinhos do mesmo lado dividem a lateral, então não se sobrepõem. Devolve
    o polígono e a largura da frente.
    """
    proporcao = math.exp(aleatorio.uniform(0, math.log(4)))  # profundidade / largura
    largura = math.sqrt(area / proporcao)
    profundidade = largura * proporcao
    frente = lado * LARGURA_ESTRADA / 2
    fundo = frente + lado * profundidade
    meio_do_fundo = [
        (inicio + largura * t, fundo + lado * profundidade * aleatorio.uniform(-0.08, 0.08))
        for t in sorted((aleatorio.uniform(0.15, 0.85) for _ in range(aleatorio.randint(1, 3))), reverse=True)
    ]
    pontos = [(inicio, frente), (inicio + largura, frente), (inicio + largura, fundo), *meio_do_fundo, (inicio, fundo)]
    return Polygon(pontos), largura


def _estrada(modulo_fiscal: int, pesos: list[float], quantidade: int, aleatorio: random.Random) -> tuple[list[Polygon], float]:
    """Lotes dos dois lados de uma estrada sobre o eixo x e o deslocamento que a centra na origem."""
    lotes, comprimentos = [], []
    for lado in (1, -1):
        posicao = 0.0
        for _ in range(quantidade // 2 if lado == 1 else quantidade - quantidade // 2):
            if aleatorio.random() < 0.05:
                posicao += aleatorio.uniform(20, 200)  # trecho sem lote
            lote, largura = _lote_local(posicao, _area_sorteada(modulo_fiscal, pesos, aleatorio), lado, aleatorio)
            lotes.append(lote)
            posicao += largura
        comprimentos.append(posicao)
    return lotes, -max(comprimentos) / 2


def _posicionar(lotes: list[Polygon], deslocamento: float, centro: tuple[float, float], angulo: float) -> np.ndarray:
    """Centra a estrada na origem, gira e leva para `centro`, todos os lotes de uma vez."""
    cosseno, seno = math.cos(angulo), math.sin(angulo)

    def mover(xy):
        x, y = xy[:, 0] + deslocamento, xy[:, 1]
        return np.column_stack((centro[0] + cosseno * x - seno * y, centro[1] + seno * x + cosseno * y))

    return shapely.transform(np.array(lotes, dtype=object), mover)


def gerar_lotes(municipio: dict, quantidade: int, ocupados: list, aleatorio: random.Random) -> list[Polygon]:
    """Lotes que cabem no município sem encostar nos já ocupados (outros lotes e açudes)."""
    limite = municipio["limite"]
    # Cada município põe mais ou menos lotes nas faixas acima de 1 MF, para o Gini variar no mapa.
    fator = math.exp(aleatorio.uniform(math.log(0.4), math.log(2.5)))
    pesos = [FAIXAS[0][0]] + [peso * fator for peso, _, _ in FAIXAS[1:]]
    lotes = []
    tentativas = 0
    while len(lotes) < quantidade and tentativas < quantidade * TENTATIVAS_POR_LOTE:
        restantes = quantidade - len(lotes)
        tamanho = min(restantes, aleatorio.randint(6, 30))
        tentativas += tamanho
        estrada, deslocamento = _estrada(municipio["modulo_fiscal"], pesos, tamanho, aleatorio)
        candidatos = _posicionar(estrada, deslocamento, _ponto_dentro(limite, aleatorio), aleatorio.uniform(0, math.pi))
        cabem = shapely.contains(limite, candidatos)
        if ocupados or lotes:
            colidem = shapely.STRtree(ocupados + lotes).query(candidatos, predicate="intersects")[0]
            cabem[colidem] = False
        lotes.extend(candidatos[cabem])
    return lotes[:quantidade]


def _acude(municipio: dict, ocupados: list, aleatorio: random.Random) -> Polygon | None:
    """Polígono irregular de espelho d'água, inteiro no município e longe dos outros."""
    limite = municipio["limite"]
    for _ in range(30):
        area = math.exp(aleatorio.uniform(math.log(15), math.log(3000))) * 10_000
        raio = math.sqrt(area / math.pi)
        centro_x, centro_y = _ponto_dentro(limite, aleatorio)
        fases = [aleatorio.uniform(0, 2 * math.pi) for _ in range(3)]
        pontos = []
        for i in range(48):
            angulo = 2 * math.pi * i / 48
            r = raio * (1 + 0.25 * math.sin(2 * angulo + fases[0]) + 0.15 * math.sin(3 * angulo + fases[1])
                        + 0.08 * math.sin(5 * angulo + fases[2]))
            pontos.append((centro_x + r * math.cos(angulo), centro_y + r * math.sin(angulo)))
        acude = Polygon(pontos)
        if shapely.contains(limite, acude) and not any(acude.intersects(o) for o in ocupados):
            return acude
    return None


class Gerador:
    def __init__(self, semente: int):
        self.aleatorio = random.Random(semente)
        self.para_wgs84 = _transformador(SRID_UTM, SRID_WGS84)
        self.proximo_lote = 1
        self.proximo_proprietario = 1
        self.proximo_imovel = 1

    def _proprietario(self, donos_do_municipio: list[tuple[str, int]]) -> tuple[str, str]:
        """Nome e pessoa_id. Quem já tem lote ganha outro com chance proporcional aos que tem."""
        if self.aleatorio.random() < SEM_PROPRIETARIO:
            return "", ""
        if donos_do_municipio and self.aleatorio.random() < REPETE_PROPRIETARIO:
            dono = self.aleatorio.choice(donos_do_municipio)
        else:
            numero = self.proximo_proprietario
            self.proximo_proprietario += 1
            dono = (_sortear(self.aleatorio, PROPRIETARIOS).format(n=f"{numero:06d}"), str(100000 + numero))
        donos_do_municipio.append(dono)
        return dono

    def _imovel(self, categoria_do_lote: str) -> str:
        if self.aleatorio.random() < 0.003:
            return ""
        grande = categoria_do_lote in ("Média Propriedade", "Grande Propriedade")
        numero = self.proximo_imovel
        self.proximo_imovel += 1
        return f"{_sortear(self.aleatorio, IMOVEIS_GRANDES if grande else IMOVEIS_PEQUENOS)} {numero:06d}"

    def _digitos(self, minimo: int, maximo: int) -> str:
        quantidade = self.aleatorio.randint(minimo, maximo)
        return str(self.aleatorio.randrange(10 ** (quantidade - 1), 10**quantidade))

    def _datas(self) -> tuple[str, str]:
        if self.aleatorio.random() >= COM_DATA:
            return "", ""
        segundos = self.aleatorio.uniform(0, (FIM_DATAS - INICIO_DATAS).total_seconds())
        data = INICIO_DATAS + timedelta(seconds=int(segundos))
        texto = data.strftime("%Y-%m-%d %H:%M:%S" if self.aleatorio.random() < 0.55 else "%Y-%m-%d")
        return texto, texto

    def linhas_malha(self, municipio: dict, lotes: list[Polygon]) -> list[dict]:
        donos = []
        linhas = []
        nome = municipio["nome"]
        # Geometrias de todos os lotes do município de uma vez: projeção, EWKB, área e centroide.
        multipoligonos = shapely.multipolygons(lotes, indices=np.arange(len(lotes)))
        ewkb_utm = _ewkb(multipoligonos, SRID_UTM)
        ewkb_wgs84 = _ewkb(self.para_wgs84(multipoligonos), SRID_WGS84)
        areas = shapely.area(multipoligonos) / 10_000
        centroides = shapely.centroid(multipoligonos)
        centroides_x, centroides_y = shapely.get_x(centroides), shapely.get_y(centroides)
        for i in range(len(lotes)):
            area = float(areas[i])
            categoria_do_lote = categoria(area, municipio["modulo_fiscal"])
            situacao = _sortear(self.aleatorio, SITUACOES)
            proprietario, pessoa_id = self._proprietario(donos)
            criacao, modificacao = self._datas()
            sorteio_distrito = self.aleatorio.random()
            if sorteio_distrito < 0.8:
                distrito, codigo_distrito = nome.replace("_", " ").upper(), municipio["codigo"] + "05"
            elif sorteio_distrito < 0.9:
                distrito, codigo_distrito = "INDEFINIDO", municipio["codigo"] + "99"
            else:
                distrito, codigo_distrito = "", ""
            com_titulo = 0.9 if situacao == "Área Registrada (Domínio)" else 0.45
            linhas.append({
                "lote_id": self.proximo_lote,
                "pessoa_id": pessoa_id,
                "nome_municipio": nome,
                "nome_proprietario": proprietario,
                "imovel": self._imovel(categoria_do_lote),
                "nome_distrito": distrito,
                "codigo_distrito": codigo_distrito,
                "ponto_de_referencia": self.aleatorio.choice(REFERENCIAS) if self.aleatorio.random() < 0.9 else "",
                "data_criacao_lote": criacao,
                "codigo_municipio": municipio["codigo"],
                "geometry_31984": ewkb_utm[i],
                "centroide": f"POINT({float(centroides_x[i])} {float(centroides_y[i])})",
                "data_modificacao_lote": modificacao,
                "situacao_juridica": situacao,
                "numero_incra": self._digitos(13, 13) if self.aleatorio.random() < COM_NUMERO_INCRA else "",
                "numero_titulo": self._digitos(5, 6) if self.aleatorio.random() < com_titulo else "",
                "numero_lote": f"{i + 1:04d}",
                "nome_municipio_original": _nome_original(nome),
                "regiao_administrativa": municipio["regiao"],
                "modulo_fiscal": municipio["modulo_fiscal"],
                "area": area,
                "categoria": categoria_do_lote,
                "geometry": ewkb_wgs84[i],
                "ehquilombo": "f",
                "ehindigena": "f",
                "ehassentamento": "f",
            })
            self.proximo_lote += 1
        return linhas

    def linha_reservatorio(self, numero: int, municipio: dict, acude: Polygon) -> dict:
        area = acude.area / 10_000
        centro = acude.centroid
        wgs84 = self.para_wgs84(MultiPolygon([acude]))
        jusante = self.aleatorio.random() < 0.4
        return {
            "wkt_geom": shapely.to_wkt(wgs84, rounding_precision=-1),
            "id_sagreh": numero,
            "nome": f"Açude Fictício {numero:03d}",
            "proprietario": _sortear(self.aleatorio, DONOS_RESERVATORIO),
            "gerencia": self.aleatorio.choice(GERENCIAS),
            "reg_hidrog": self.aleatorio.choice(REGIOES_HIDROGRAFICAS),
            "ini_monito": f"{self.aleatorio.randint(1986, 2015)}/01/01",
            "ano_constr": self.aleatorio.randint(1910, 2012),
            "ri": f"Rio Fictício {numero:03d}",
            "o_barrad": f"Açude Fictício {self.aleatorio.randint(1, 999):03d}" if jusante else "NULL",
            "ac_jusante": self.aleatorio.randint(1, 30) if jusante else 0,
            "id_ac_jus": round(area * self.aleatorio.uniform(0.9, 1.0), 2),
            "area_ha": area,
            "capacid_m3": round(area * 10_000 * self.aleatorio.uniform(3, 12) / 1_000_000, 2),
            "cot_vert_m": round(self.aleatorio.uniform(50, 400), 1),
            "lg_vert_m": round(self.aleatorio.uniform(20, 300)),
            "cot_td_m": self.aleatorio.choice(VERTEDOUROS),
            "tipo_verte": self.aleatorio.randint(1, 3),
            "x": round(centro.x),
            "y": round(centro.y),
            "nome_municipio_original": _nome_por_extenso(municipio["nome"]),
            "nome_municipio": municipio["nome"],
            "geometry": _ewkb(wgs84, SRID_WGS84),
        }


def _conferir_saida(saida: Path, origem: Path) -> None:
    if saida == origem.resolve():
        raise ValueError(f"A saída não pode ser a pasta de origem ({origem}): os CSVs reais seriam sobrescritos.")
    if saida.exists() and any(saida.iterdir()) and not (saida / ARQUIVO_MARCA).exists():
        raise ValueError(f"A pasta {saida} já tem arquivos que não foram gerados por este script.")


def gerar(origem: Path, saida: Path, lotes_por_municipio: int = 250, reservatorios: int = 60,
          semente: int = 2026, municipios: set[str] | None = None) -> dict:
    """Grava os CSVs sintéticos em `saida` e devolve um resumo do que foi gerado."""
    saida = saida.expanduser().resolve()
    _conferir_saida(saida, origem)
    gerador = Gerador(semente)
    lista = ler_municipios(origem, municipios)
    area_media = sum(m["area_km2"] for m in lista) / len(lista)

    ocupados = {m["nome"]: [] for m in lista}
    linhas_reservatorios = []
    for numero in range(1, reservatorios + 1):
        municipio = gerador.aleatorio.choice(lista)
        acude = _acude(municipio, ocupados[municipio["nome"]], gerador.aleatorio)
        if acude is not None:
            ocupados[municipio["nome"]].append(acude)
            linhas_reservatorios.append(gerador.linha_reservatorio(len(linhas_reservatorios) + 1, municipio, acude))

    linhas_malha = []
    for municipio in lista:
        # Os maiores que a média ganham mais lotes, até o triplo. O dashboard só calcula o
        # Gini de municípios com 200 lotes ou mais (paginaConcentracao.LIMITE_MINIMO_IMOVEIS).
        escala = min(max(municipio["area_km2"] / area_media, 1.0), 3.0)
        lotes = gerar_lotes(municipio, round(lotes_por_municipio * escala), ocupados[municipio["nome"]], gerador.aleatorio)
        linhas_malha.extend(gerador.linhas_malha(municipio, lotes))

    saida.mkdir(parents=True, exist_ok=True)
    for nome, colunas, linhas in ((ARQUIVO_MALHA, COLUNAS_MALHA, linhas_malha),
                                  (ARQUIVO_RESERVATORIOS, COLUNAS_RESERVATORIOS, linhas_reservatorios)):
        with open(saida / nome, "w", encoding="utf-8", newline="") as arquivo:
            escritor = csv.DictWriter(arquivo, fieldnames=colunas, lineterminator="\n")
            escritor.writeheader()
            escritor.writerows(linhas)
    for nome in (ARQUIVO_MUNICIPIOS, ARQUIVO_REGIOES, ARQUIVO_ASSENTAMENTOS):
        shutil.copyfile(origem / nome, saida / nome)
    (saida / ARQUIVO_MARCA).write_text(LEIA_ME.format(semente=semente, saida=saida), encoding="utf-8")

    categorias = {}
    for linha in linhas_malha:
        categorias[linha["categoria"]] = categorias.get(linha["categoria"], 0) + 1
    return {
        "municipios": len(lista),
        "lotes": len(linhas_malha),
        "proprietarios": len({l["nome_proprietario"] for l in linhas_malha if l["nome_proprietario"]}),
        "categorias": categorias,
        "reservatorios": len(linhas_reservatorios),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Gera CSVs sintéticos para o importer_all.py.")
    parser.add_argument("--saida", type=Path, default=RAIZ / "datasets_sinteticos", help="pasta de destino")
    parser.add_argument("--origem", type=Path, default=RAIZ / "datasets", help="pasta com os CSVs públicos")
    parser.add_argument("--lotes-por-municipio", type=int, default=250,
                        help="lotes por município; os maiores que a média ganham até o triplo")
    parser.add_argument("--reservatorios", type=int, default=60, help="quantidade de açudes")
    parser.add_argument("--semente", type=int, default=2026, help="semente do sorteio")
    parser.add_argument("--municipios", help="só estes municípios, separados por vírgula (ex.: salitre,quixada)")
    argumentos = parser.parse_args()

    inicio = time.monotonic()
    filtro = {m.strip() for m in argumentos.municipios.split(",") if m.strip()} if argumentos.municipios else None
    try:
        resumo = gerar(argumentos.origem, argumentos.saida, argumentos.lotes_por_municipio,
                       argumentos.reservatorios, argumentos.semente, filtro)
    except (ValueError, FileNotFoundError) as erro:
        sys.exit(f"ERRO: {erro}")
    print(f"{resumo['lotes']} lotes em {resumo['municipios']} municípios, de {resumo['proprietarios']} proprietários; "
          f"{resumo['reservatorios']} açudes. ({time.monotonic() - inicio:.0f} s)")
    for nome, quantidade in sorted(resumo["categorias"].items(), key=lambda item: -item[1]):
        print(f"  {nome}: {quantidade}")
    print(f"Arquivos em {argumentos.saida.expanduser().resolve()}")


if __name__ == "__main__":
    main()
