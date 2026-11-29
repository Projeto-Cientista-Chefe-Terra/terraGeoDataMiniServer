"""Testes de scripts/gerar_dados_sinteticos.py: formato do importer_all.py, geometrias e nomes fictícios."""
import csv
import importlib.util
import sys
from pathlib import Path

import pytest
import shapely

from config import Settings
from data_service import privacidade as pv

RAIZ = Path(__file__).resolve().parent.parent
DATASETS = RAIZ / "datasets"
MUNICIPIOS = {"salitre", "quixada", "eusebio"}

_especificacao = importlib.util.spec_from_file_location("gerar_dados_sinteticos", RAIZ / "scripts" / "gerar_dados_sinteticos.py")
gds = importlib.util.module_from_spec(_especificacao)
_especificacao.loader.exec_module(gds)

# Colunas que import_malha_fundiaria() exige no CSV (importer_all.py).
COLUNAS_EXIGIDAS_PELO_IMPORTER = {
    "lote_id", "pessoa_id", "nome_municipio", "nome_proprietario", "imovel", "nome_distrito",
    "codigo_distrito", "ponto_de_referencia", "data_criacao_lote", "codigo_municipio",
    "geometry_31984", "centroide", "data_modificacao_lote", "situacao_juridica", "numero_incra",
    "numero_titulo", "numero_lote", "nome_municipio_original", "regiao_administrativa",
    "modulo_fiscal", "ehquilombo", "ehindigena", "ehassentamento", "area", "categoria", "geometry",
}


def _ler(caminho: Path) -> tuple[list[str], list[dict]]:
    csv.field_size_limit(sys.maxsize)
    with open(caminho, encoding="utf-8", newline="") as arquivo:
        leitor = csv.DictReader(arquivo)
        return leitor.fieldnames, list(leitor)


@pytest.fixture(scope="module")
def pasta(tmp_path_factory):
    saida = tmp_path_factory.mktemp("sinteticos")
    gds.gerar(DATASETS, saida, lotes_por_municipio=60, reservatorios=4, semente=7, municipios=MUNICIPIOS)
    return saida


@pytest.fixture(scope="module")
def malha(pasta):
    return _ler(pasta / gds.ARQUIVO_MALHA)


@pytest.fixture(scope="module")
def reservatorios(pasta):
    return _ler(pasta / gds.ARQUIVO_RESERVATORIOS)


@pytest.fixture(scope="module")
def limites():
    return {m["nome"]: m for m in gds.ler_municipios(DATASETS, MUNICIPIOS)}


def test_colunas_sao_as_da_malha_real(malha, reservatorios):
    assert malha[0] == gds.COLUNAS_MALHA
    assert COLUNAS_EXIGIDAS_PELO_IMPORTER <= set(malha[0])
    assert reservatorios[0] == gds.COLUNAS_RESERVATORIOS


def test_gera_lotes_em_todos_os_municipios_pedidos(malha):
    _, linhas = malha
    assert {l["nome_municipio"] for l in linhas} == MUNICIPIOS
    assert len(linhas) > 100
    assert len({l["lote_id"] for l in linhas}) == len(linhas)
    por_municipio = {}
    for linha in linhas:
        por_municipio.setdefault(linha["nome_municipio"], []).append(linha["numero_lote"])
    assert all(len(set(numeros)) == len(numeros) for numeros in por_municipio.values())


def test_lote_cabe_no_municipio_e_area_e_categoria_batem(malha, limites):
    _, linhas = malha
    for linha in linhas:
        municipio = limites[linha["nome_municipio"]]
        lote = shapely.from_wkb(bytes.fromhex(linha["geometry_31984"]))
        assert shapely.get_srid(lote) == gds.SRID_UTM
        assert lote.geom_type == "MultiPolygon" and lote.is_valid
        assert municipio["limite"].contains(lote)
        area = float(linha["area"])
        assert area == pytest.approx(lote.area / 10_000)
        assert linha["categoria"] == gds.categoria(area, int(linha["modulo_fiscal"]))
        assert int(linha["modulo_fiscal"]) == municipio["modulo_fiscal"]
        assert linha["regiao_administrativa"] == municipio["regiao"]
        assert linha["codigo_municipio"] == municipio["codigo"]
        assert shapely.from_wkt(linha["centroide"]).equals_exact(lote.centroid, 1e-6)
        wgs84 = shapely.from_wkb(bytes.fromhex(linha["geometry"]))
        assert shapely.get_srid(wgs84) == gds.SRID_WGS84
        assert -41.5 < wgs84.centroid.x < -37 and -8 < wgs84.centroid.y < -2.5


def test_lotes_e_acudes_nao_se_sobrepoem(malha, reservatorios):
    # Em UTM, onde os lotes são desenhados. Em graus, a lateral comum de vizinhos com
    # profundidades diferentes deixa de ser reta e sobra uma lasca de milímetros.
    para_utm = gds._transformador(gds.SRID_WGS84, gds.SRID_UTM)
    geometrias = [shapely.from_wkb(bytes.fromhex(l["geometry_31984"])) for l in malha[1]]
    geometrias += [para_utm(shapely.from_wkb(bytes.fromhex(r["geometry"]))) for r in reservatorios[1]]
    arvore = shapely.STRtree(geometrias)
    for i, geometria in enumerate(geometrias):
        for j in arvore.query(geometria, predicate="intersects"):
            if j != i:
                # Vizinhos da mesma estrada só dividem a lateral: a interseção é uma linha, com
                # área de arredondamento (1e-6 m² numa lateral de 1 km).
                assert geometria.intersection(geometrias[j]).area < 1e-3


def test_tem_todas_as_categorias_e_situacoes(pasta):
    _, linhas = _ler(pasta / gds.ARQUIVO_MALHA)
    categorias = {l["categoria"] for l in linhas}
    assert {"Pequena Propriedade < 1 MF", "Pequena Propriedade", "Média Propriedade"} <= categorias
    assert {l["situacao_juridica"] for l in linhas} <= {s for s, _ in gds.SITUACOES}


def test_todo_nome_e_ficticio(malha):
    _, linhas = malha
    for linha in linhas:
        for coluna in ("nome_proprietario", "imovel"):
            assert linha[coluna] == "" or "FICTICI" in linha[coluna]


@pytest.mark.parametrize("modelo, juridica", [
    ("PESSOA FICTICIA {n}", False),
    ("ESPOLIO DE PESSOA FICTICIA {n}", False),
    ("PESSOA FICTICIA {n} ME", False),
    ("ASSOCIACAO FICTICIA {n}", True),
    ("AGROPECUARIA FICTICIA {n} LTDA", True),
    ("EMPRESA FICTICIA {n} S/A", True),
    ("PREFEITURA FICTICIA {n}", True),
    ("COOPERATIVA FICTICIA {n}", True),
    ("PAROQUIA FICTICIA {n}", True),
])
def test_regra_da_lgpd_classifica_cada_modelo_de_nome(modelo, juridica):
    assert modelo in {m for m, _ in gds.PROPRIETARIOS}
    assert pv.eh_pessoa_juridica(modelo.format(n="000001")) is juridica


def test_pessoa_id_acompanha_o_proprietario(malha):
    _, linhas = malha
    ids = {}
    for linha in linhas:
        assert (linha["nome_proprietario"] == "") == (linha["pessoa_id"] == "")
        if linha["nome_proprietario"]:
            assert ids.setdefault(linha["nome_proprietario"], linha["pessoa_id"]) == linha["pessoa_id"]
    assert len(ids) < len(linhas)  # há proprietários com mais de um lote


def test_reservatorio_tem_wkt_e_ewkb_da_mesma_geometria(reservatorios, limites):
    _, linhas = reservatorios
    assert linhas
    for linha in linhas:
        ewkb = shapely.from_wkb(bytes.fromhex(linha["geometry"]))
        assert shapely.from_wkt(linha["wkt_geom"]).equals_exact(ewkb, 1e-9)
        assert linha["nome_municipio"] in limites
        assert linha["proprietario"] in {"Estado", "DNOCS", "Prefeitura", "Particular"}


def test_copia_os_csvs_publicos(pasta):
    for nome in (gds.ARQUIVO_MUNICIPIOS, gds.ARQUIVO_REGIOES, gds.ARQUIVO_ASSENTAMENTOS):
        assert (pasta / nome).read_bytes() == (DATASETS / nome).read_bytes()
    assert (pasta / gds.ARQUIVO_MARCA).exists()


def test_mesma_semente_gera_os_mesmos_arquivos(tmp_path):
    for nome, semente in (("a", 1), ("b", 1), ("c", 2)):
        gds.gerar(DATASETS, tmp_path / nome, lotes_por_municipio=20, reservatorios=1, semente=semente, municipios={"salitre"})
    lidos = {nome: (tmp_path / nome / gds.ARQUIVO_MALHA).read_bytes() for nome in "abc"}
    assert lidos["a"] == lidos["b"]
    assert lidos["a"] != lidos["c"]


def test_recusa_sobrescrever_dados_que_nao_gerou(tmp_path):
    with pytest.raises(ValueError, match="origem"):
        gds.gerar(DATASETS, DATASETS, municipios={"salitre"})
    alheia = tmp_path / "alheia"
    alheia.mkdir()
    (alheia / gds.ARQUIVO_MALHA).write_text("dados reais", encoding="utf-8")
    with pytest.raises(ValueError, match="não foram gerados"):
        gds.gerar(DATASETS, alheia, municipios={"salitre"})
    assert (alheia / gds.ARQUIVO_MALHA).read_text(encoding="utf-8") == "dados reais"


def test_recusa_municipio_desconhecido(tmp_path):
    with pytest.raises(ValueError, match="atlantida"):
        gds.gerar(DATASETS, tmp_path / "x", municipios={"salitre", "atlantida"})


def test_importer_le_a_pasta_de_datasets_dir(monkeypatch):
    assert Settings().DATASETS_DIR == "datasets"
    monkeypatch.setenv("DATASETS_DIR", "/tmp/sinteticos")
    assert Settings().DATASETS_DIR == "/tmp/sinteticos"
