"""Funcoes puras de normalizacao e calculo de metricas de dominio."""

from __future__ import annotations

import re
import unicodedata
from typing import Literal

CategoriaCadastur = Literal["hospedagem", "agencia", "guia", "transporte", "outros"]


def normalize_text(value: str) -> str:
    """Remove acentos, espacos duplicados e converte para maiusculas."""
    decomposed = unicodedata.normalize("NFKD", value)
    ascii_only = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    return re.sub(r"\s+", " ", ascii_only).strip().upper()


def normalize_cadastur_category(raw: str) -> CategoriaCadastur:
    """Mapeia descricoes variadas do Cadastur para categorias canonicas."""
    norm = normalize_text(raw)
    if "HOSPED" in norm or "HOTEL" in norm or "POUSADA" in norm:
        return "hospedagem"
    if "AGENCIA" in norm:
        return "agencia"
    if "GUIA" in norm:
        return "guia"
    if "TRANSPORT" in norm:
        return "transporte"
    return "outros"


def compute_load_factor(passageiros_pagos: int, assentos_ofertados: int) -> float:
    """Calcula taxa de ocupacao (load factor) com guarda contra divisao por zero."""
    if assentos_ofertados <= 0 or passageiros_pagos < 0:
        return 0.0
    return round(passageiros_pagos / assentos_ofertados, 4)
