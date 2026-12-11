"""Testes unitarios para normalizacao e regras de dominio."""

from turismo_lakehouse.silver.normalize import (
    compute_load_factor,
    normalize_cadastur_category,
    normalize_text,
)


def test_normalize_text_removes_accents_and_extra_spaces() -> None:
    assert normalize_text("  São   José  do   Rio Preto ") == "SAO JOSE DO RIO PRETO"
    assert normalize_text("Florianópolis") == "FLORIANOPOLIS"


def test_normalize_cadastur_category() -> None:
    assert normalize_cadastur_category("Meios de Hospedagem") == "hospedagem"
    assert normalize_cadastur_category("Agência de Turismo") == "agencia"
    assert normalize_cadastur_category("Guia de Turismo") == "guia"
    assert normalize_cadastur_category("Transportadora Turística") == "transporte"
    assert normalize_cadastur_category("Parque Temático") == "outros"


def test_compute_load_factor_guards() -> None:
    assert compute_load_factor(180, 200) == 0.9
    assert compute_load_factor(100, 0) == 0.0
    assert compute_load_factor(-1, 100) == 0.0
