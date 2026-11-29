"""Testes de scripts/converter_csv_geoapi.py: colunas do importer_all.py, pseudônimos, poligonais e chave do lote."""
import importlib.util
from pathlib import Path

import pandas as pd
import pytest
import shapely
from shapely.geometry import MultiPolygon, box

from data_service import privacidade as pv

RAIZ = Path(__file__).resolve().parent.parent

_especificacao = importlib.util.spec_from_file_location("converter_csv_geoapi", RAIZ / "scripts" / "converter_csv_geoapi.py")
conv = importlib.util.module_from_spec(_especificacao)
_especificacao.loader.exec_module(conv)

COLUNAS_EXIGIDAS_PELO_IMPORTER = {
    "lote_id", "pessoa_id", "nome_municipio", "nome_proprietario", "imovel", "nome_distrito",
    "codigo_distrito", "ponto_de_referencia", "data_criacao_lote", "codigo_municipio",
    "geometry_31984", "centroide", "data_modificacao_lote", "situacao_juridica", "numero_incra",
    "numero_titulo", "numero_lote", "nome_municipio_original", "regiao_administrativa",
    "modulo_fiscal", "ehquilombo", "ehindigena", "ehassentamento", "area", "categoria", "geometry",
}
SALITRE, QUIXADA = "2311959", "2311306"
# CPFs fictícios com dígitos verificadores válidos.
CPF_JOSE, CPF_OUTRO_JOSE, CPF_PEDRO = "12345678909", "98765432100", "52998224725"
REGIOES = pd.DataFrame([
    {"regiao_administrativa": "CARIRI", "nome_municipio": "salitre", "modulo_fiscal": "70.0"},
    {"regiao_administrativa": "SERTÃO CENTRAL", "nome_municipio": "quixada", "modulo_fiscal": "50.0"},
])


def _ewkb_quadrado(lado_metros: float) -> str:
    """Quadrado em UTM 24S (perto de 39° O, 7,2° S), em EWKB hexadecimal com SRID 31984."""
    quadrado = MultiPolygon([box(500000, 9200000, 500000 + lado_metros, 9200000 + lado_metros)])
    return shapely.to_wkb(shapely.set_srid(quadrado, 31984), hex=True, include_srid=True)


EWKB_VAZIO = shapely.to_wkb(shapely.set_srid(MultiPolygon(), 31984), hex=True, include_srid=True)


def _lote_planilha(lote_id, proprietario="", imovel="SITIO BOM JESUS", municipio="SALITRE", municipio_id=SALITRE, **extra):
    """Linha da planilha sem poligonal (formato do geoapi_24112026.csv)."""
    linha = {
        "lote_id": str(lote_id), "proprietario": proprietario, "telefone_proprietario": "(88)99999-0000",
        "imovel": imovel, "codigo_distrito": "231195905", "municipio_id": municipio_id,
        "nome_distrito": "Salitre", "ponto_de_referencia": "CE 292 A 5 KM", "situacao_juridica": "Posse por Simples Ocupação",
        "numero_incra": "9999386272247", "numero_lote": f"{lote_id:05d}", "nome_municipio": municipio,
        "numero_titulo": "", "data_emissao_do_titulo": "",
    }
    linha.update(extra)
    return linha


def _lote_consulta(lote_id, proprietario="", geometria=None, municipio="SALITRE", municipio_id=SALITRE, **extra):
    """Linha da consulta do webservice (formato do geoapi_26112026_2.csv), com poligonal."""
    linha = {
        "lote_id": str(lote_id), "numero_lote": f"{lote_id:05d}", "codigo_municipio": municipio_id,
        "nome_municipio_original": municipio, "nome_municipio": municipio.lower(), "imovel": "SITIO BOM JESUS",
        "nome_proprietario": proprietario, "cpf_proprietario": "", "cnpj_proprietario": "",
        "situacao_juridica": "Posse por Simples Ocupação", "numero_incra": "9999386272247",
        "data_criacao_lote": "2015-06-17 00:00:00", "data_modificacao_lote": "2026-11-26 14:01:00.123",
        "codigo_distrito": "231195905", "nome_distrito": "SALITRE", "ponto_de_referencia": "CE 292 A 5 KM",
        "numero_titulo": "", "geometry_31984": _ewkb_quadrado(100.0) if geometria is None else geometria,
        "area_ha": "1.0", "latitude": "-7.2", "longitude": "-39.0",
    }
    linha.update(extra)
    return linha


def _lote_anterior(lote_id, lado_metros=100.0, municipio_id=SALITRE, nome_municipio="salitre"):
    return {
        "lote_id": str(lote_id), "geometry_31984": _ewkb_quadrado(lado_metros), "centroide": "POINT(500050 9200050)",
        "geometry": "", "data_criacao_lote": "2024-01-11", "data_modificacao_lote": "2024-01-11",
        "nome_municipio": nome_municipio, "codigo_municipio": municipio_id, "numero_lote": f"{lote_id:05d}",
        "situacao_juridica": "Posse por Simples Ocupação",
    }


@pytest.fixture(scope="module")
def planilha():
    geoapi = pd.DataFrame([
        _lote_planilha(1, "JOSÉ DA SILVA"),
        _lote_planilha(2, "jose da silva "),  # mesmo nome normalizado: mesmo pseudônimo
        _lote_planilha(3, "AGROPECUARIA BOA VISTA LTDA"),
        _lote_planilha(4, ""),
        _lote_planilha(5, "MARIA SOUZA", imovel="ASSENTAMENTO SANTA ROSA"),
        _lote_planilha(6, "COMUNIDADE QUILOMBOLA DO SITIO", ponto_de_referencia="123.456.789-09 AO BONITO 2 KM"),
        _lote_planilha(7, "ANTONIO PEREIRA", municipio="QUIXADÁ", municipio_id=QUIXADA),  # sem poligonal
        # Mesmo lote_id 8 da malha anterior, mas em outro município: é outro lote.
        _lote_planilha(8, "CARLOS LIMA", municipio="QUIXADÁ", municipio_id=QUIXADA),
    ])
    anterior = pd.DataFrame([_lote_anterior(i) for i in (1, 2, 3, 4, 5)] + [_lote_anterior(6, 3000.0), _lote_anterior(8), _lote_anterior(99)])
    return conv.converter(geoapi, anterior, REGIOES)


@pytest.fixture(scope="module")
def consulta():
    geoapi = pd.DataFrame([
        _lote_consulta(1, "JOSÉ DA SILVA", cpf_proprietario=CPF_JOSE),
        _lote_consulta(2, "PREFEITURA MUNICIPAL DE SALITRE"),
        _lote_consulta(3, "MARIA SOUZA", geometria=""),  # sem poligonal
        _lote_consulta(4, "ANTONIO PEREIRA", geometria=EWKB_VAZIO),  # multipolígono sem pontos
        _lote_consulta(5, "JOSÉ DA SILVA", municipio="QUIXADÁ", municipio_id=QUIXADA, geometria=_ewkb_quadrado(1000.0),
                       cpf_proprietario="123.456.789-09"),
    ])
    return conv.converter(geoapi, pd.DataFrame([_lote_anterior(1), _lote_anterior(77)]), REGIOES)


def _por_lote(resultado):
    return resultado["malha"].set_index("lote_id")


# ---- Formato da planilha (sem poligonal): poligonal da malha anterior -----------------

def test_colunas_sao_as_do_importer_all(planilha, consulta):
    for resultado in (planilha, consulta):
        assert list(resultado["malha"].columns) == conv.COLUNAS_MALHA
    assert set(conv.COLUNAS_MALHA) == COLUNAS_EXIGIDAS_PELO_IMPORTER


def test_pessoa_fisica_vira_pseudonimo_estavel(planilha):
    malha = _por_lote(planilha)
    assert malha.loc["1", "nome_proprietario"] == "PESSOA FISICA 000001"
    assert malha.loc["2", "nome_proprietario"] == "PESSOA FISICA 000001"
    assert malha.loc["5", "nome_proprietario"] == "PESSOA FISICA 000002"
    assert not pv.eh_pessoa_juridica(malha.loc["1", "nome_proprietario"])
    assert (malha["pessoa_id"] == "").all()


def test_pessoa_juridica_fica_e_nome_vazio_continua_vazio(planilha):
    malha = _por_lote(planilha)
    assert malha.loc["3", "nome_proprietario"] == "AGROPECUARIA BOA VISTA LTDA"
    assert malha.loc["4", "nome_proprietario"] == ""


def test_nenhum_nome_de_pessoa_fisica_sobra(planilha):
    nomes = set(planilha["malha"]["nome_proprietario"]) | set(planilha["sem_geometria"]["nome_proprietario"])
    assert not nomes & {"JOSÉ DA SILVA", "jose da silva", "MARIA SOUZA", "ANTONIO PEREIRA", "CARLOS LIMA"}


def test_marcas_usam_o_nome_verdadeiro(planilha):
    malha = _por_lote(planilha)
    assert malha.loc["5", "ehassentamento"] == "t"
    assert malha.loc["6", "ehquilombo"] == "t"
    assert malha.loc["1", ["ehquilombo", "ehindigena", "ehassentamento"]].tolist() == ["f", "f", "f"]


def test_cpf_sai_do_texto_livre_e_incra_fica(planilha):
    malha = _por_lote(planilha)
    assert malha.loc["6", "ponto_de_referencia"] == f"{conv.TEXTO_CPF} AO BONITO 2 KM"
    assert malha.loc["1", "numero_incra"] == "9999386272247"
    assert planilha["resumo"]["CPFs apagados do texto livre"] == 1


def test_area_e_categoria_pelo_modulo_fiscal(planilha):
    malha = _por_lote(planilha)
    assert float(malha.loc["1", "area"]) == pytest.approx(1.0)  # 100 m x 100 m
    assert malha.loc["1", "categoria"] == "Pequena Propriedade < 1 MF"
    assert float(malha.loc["6", "area"]) == pytest.approx(900.0)  # 9 MF de 70 ha
    assert malha.loc["6", "categoria"] == "Média Propriedade"


def test_municipio_regiao_modulo_fiscal_e_datas(planilha):
    lote = _por_lote(planilha).loc["1"]
    assert (lote["nome_municipio"], lote["nome_municipio_original"]) == ("salitre", "Salitre")
    assert (lote["regiao_administrativa"], lote["modulo_fiscal"], lote["codigo_municipio"]) == ("CARIRI", "70", SALITRE)
    assert lote["data_criacao_lote"] == "2024-01-11 00:00:00"


def test_lote_sem_poligonal_fica_de_fora(planilha):
    assert "7" not in set(planilha["malha"]["lote_id"])
    assert "7" in set(planilha["sem_geometria"]["lote_id"])


def test_chave_do_lote_inclui_o_municipio(planilha):
    # O lote 8 de Quixadá não herda a poligonal do lote 8 de Salitre.
    assert "8" not in set(planilha["malha"]["lote_id"])
    sem = planilha["sem_geometria"].set_index("lote_id")
    assert sem.loc["8", "codigo_municipio"] == QUIXADA
    # E o lote 8 de Salitre conta como ausente da exportação.
    ausentes = set(zip(planilha["ausentes"]["lote_id"], planilha["ausentes"]["codigo_municipio"]))
    assert ausentes == {("8", SALITRE), ("99", SALITRE)}
    assert planilha["resumo"]["municípios sem nenhum lote com poligonal"] == "quixada"


def test_municipio_fora_da_tabela_de_regioes_para():
    geoapi = pd.DataFrame([_lote_planilha(1, municipio="CIDADE INEXISTENTE")])
    with pytest.raises(ValueError, match="cidade_inexistente"):
        conv.converter(geoapi, pd.DataFrame([_lote_anterior(1)]), REGIOES)


def test_mesmo_lote_id_em_dois_municipios_para():
    # Seria aceito pela chave do IDACE, mas o importer_all.py tem índice único em lote_id.
    geoapi = pd.DataFrame([_lote_planilha(1), _lote_planilha(1, municipio="QUIXADÁ", municipio_id=QUIXADA)])
    with pytest.raises(ValueError, match="mais de um município"):
        conv.converter(geoapi, pd.DataFrame([_lote_anterior(1)]), REGIOES)


# ---- Formato da consulta do webservice (com poligonal) --------------------------------

def test_consulta_usa_a_poligonal_da_exportacao(consulta):
    malha = _por_lote(consulta)
    assert set(malha.index) == {"1", "2", "5"}
    assert float(malha.loc["5", "area"]) == pytest.approx(100.0)  # 1 km x 1 km
    assert consulta["resumo"]["formato da exportação"] == "consulta com poligonal"


def test_consulta_poligonal_vazia_ou_ausente_vai_para_averiguacao(consulta):
    assert sorted(consulta["sem_geometria"]["lote_id"]) == ["3", "4"]


def test_consulta_calcula_geometria_wgs84_e_centroide(consulta):
    lote = _por_lote(consulta).loc["1"]
    geometria = shapely.from_wkb(lote["geometry"])
    assert shapely.get_srid(geometria) == 4326
    centro = geometria.centroid
    assert centro.x == pytest.approx(-39.0, abs=0.01)
    assert -7.3 < centro.y < -7.1
    assert lote["centroide"] == "POINT(500050.0 9200050.0)"
    assert lote["data_modificacao_lote"] == "2026-11-26 14:01:00"


def test_consulta_tira_cpf_e_cnpj_e_mantem_pessoa_juridica(consulta):
    malha = _por_lote(consulta)
    assert "cpf_proprietario" not in consulta["malha"].columns
    assert malha.loc["1", "nome_proprietario"] == malha.loc["5", "nome_proprietario"] == "PESSOA FISICA 000001"
    assert malha.loc["2", "nome_proprietario"] == "PREFEITURA MUNICIPAL DE SALITRE"


def test_consulta_ausentes_pela_chave_do_lote(consulta):
    assert consulta["ausentes"]["lote_id"].tolist() == ["77"]


# ---- Pseudônimo pelo CPF -----------------------------------------------------------------

@pytest.fixture(scope="module")
def por_cpf():
    geoapi = pd.DataFrame([
        _lote_consulta(1, "JOSÉ DA SILVA", cpf_proprietario=CPF_JOSE),
        _lote_consulta(2, "JOSE DA SILVA", cpf_proprietario=CPF_OUTRO_JOSE),  # homônimo, outra pessoa
        _lote_consulta(3, "J. DA SILVA", cpf_proprietario="123.456.789-09"),  # mesma pessoa do lote 1
        _lote_consulta(4, "PEDRO ALVES"),  # sem CPF
        _lote_consulta(5, "Pedro Alves", cpf_proprietario="111.111.111-11"),  # CPF inválido
        _lote_consulta(6, "PEDRO ALVES", cpf_proprietario=CPF_PEDRO),
        _lote_consulta(7, "AGROPECUARIA BOA VISTA LTDA", cpf_proprietario=CPF_PEDRO),
        _lote_consulta(8, "", cpf_proprietario=CPF_JOSE),
        _lote_consulta(9, "JOSÉ DA SILVA", cpf_proprietario=CPF_JOSE, geometria=""),  # sem poligonal
    ])
    resultado = conv.converter(geoapi, pd.DataFrame([_lote_anterior(1)]), REGIOES)
    return resultado | {"codigos": _por_lote(resultado)["nome_proprietario"]}


def test_homonimos_com_cpfs_diferentes_tem_codigos_diferentes(por_cpf):
    assert por_cpf["codigos"]["1"] != por_cpf["codigos"]["2"]


def test_mesmo_cpf_com_grafias_diferentes_tem_o_mesmo_codigo(por_cpf):
    assert por_cpf["codigos"]["1"] == por_cpf["codigos"]["3"]
    sem = por_cpf["sem_geometria"].set_index("lote_id")
    assert sem.loc["9", "nome_proprietario"] == por_cpf["codigos"]["1"]


def test_sem_cpf_valido_agrupa_pelo_nome(por_cpf):
    codigos = por_cpf["codigos"]
    assert codigos["4"] == codigos["5"]
    assert codigos["6"] != codigos["4"]  # o PEDRO ALVES com CPF é outro proprietário


def test_cpf_nao_muda_pessoa_juridica_nem_nome_vazio(por_cpf):
    assert por_cpf["codigos"]["7"] == "AGROPECUARIA BOA VISTA LTDA"
    assert por_cpf["codigos"]["8"] == ""


def test_cpf_nao_chega_a_malha(por_cpf):
    for tabela in (por_cpf["malha"], por_cpf["sem_geometria"]):
        assert "cpf_proprietario" not in tabela.columns
        texto = tabela.to_csv(index=False)
        assert CPF_JOSE not in texto and "123.456.789-09" not in texto


def test_resumo_conta_pseudonimos_pelo_cpf_e_pelo_nome(por_cpf):
    resumo = por_cpf["resumo"]
    assert resumo["pseudônimos dados pelo CPF"] == 3
    assert resumo["pseudônimos dados pelo nome (sem CPF válido)"] == 1
    assert resumo["pessoas físicas com pseudônimo"] == 4


@pytest.mark.parametrize(("texto", "esperado"), [
    ("12345678909", "12345678909"),
    ("123.456.789-09", "12345678909"),
    ("1234567890", "01234567890"),  # guardado como número, sem o zero à esquerda
    ("123456797", "00123456797"),
    ("12345678900", ""),  # dígito verificador errado
    ("111.111.111-11", ""),
    ("", ""),
    ("nao informado", ""),
])
def test_cpf_valido(texto, esperado):
    assert conv.cpf_valido(texto) == esperado
