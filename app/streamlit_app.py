"""Dashboard Streamlit lendo a camada Gold (DuckDB) do Lakehouse."""

from __future__ import annotations

from pathlib import Path

import duckdb
import plotly.express as px
import streamlit as st

DB_PATH = Path("data/gold/turismo_lakehouse.duckdb")
SNAPSHOT_MART = Path("assets/gold/mart_destinos_ascensao.parquet")
SNAPSHOT_ROTAS = Path("assets/gold/rotas_mensais.parquet")

st.set_page_config(
    page_title="Brasil Turismo Lakehouse",
    page_icon="✈️",
    layout="wide",
)

st.title("✈️ Brasil Turismo Lakehouse — Destinos em Ascensao")
st.caption(
    "Arquitetura Medallion (Bronze -> Silver -> Gold) cruzando ANAC, Cadastur (MTur) e IBGE."
)

if DB_PATH.exists():
    con = duckdb.connect(str(DB_PATH), read_only=True)
    mart = con.execute("SELECT * FROM main.mart_destinos_ascensao").df()
    rotas = con.execute(
        """
        SELECT
            f.ano,
            f.mes,
            f.empresa_sigla,
            f.origem_icao,
            f.destino_icao,
            a.municipio_nome AS destino,
            f.passageiros_pagos,
            f.taxa_ocupacao,
            f.crescimento_yoy
        FROM main.fato_fluxo_aereo_mensal AS f
        LEFT JOIN main.dim_aeroporto AS a
            ON f.destino_icao = a.codigo_icao
        """
    ).df()
    con.close()
elif SNAPSHOT_MART.exists() and SNAPSHOT_ROTAS.exists():
    con = duckdb.connect(":memory:")
    mart = con.execute(f"SELECT * FROM read_parquet('{SNAPSHOT_MART.as_posix()}')").df()
    rotas = con.execute(f"SELECT * FROM read_parquet('{SNAPSHOT_ROTAS.as_posix()}')").df()
    con.close()
else:
    st.warning(
        "Dados Gold nao encontrados. Execute `python -m turismo_lakehouse.pipeline` "
        "e `dbt build` na pasta `dbt_project`."
    )
    st.stop()

anos = sorted(mart["ano"].unique().tolist(), reverse=True)
ano_sel = st.sidebar.selectbox("Ano", anos)
regioes = ["Todas"] + sorted(mart["regiao"].dropna().unique().tolist())
regiao_sel = st.sidebar.selectbox("Regiao", regioes)

df_filtrado = mart[mart["ano"] == ano_sel]
if regiao_sel != "Todas":
    df_filtrado = df_filtrado[df_filtrado["regiao"] == regiao_sel]

col1, col2, col3, col4 = st.columns(4)
col1.metric("Passageiros Pagos", f"{int(df_filtrado['total_passageiros'].sum()):,}")
col2.metric(
    "Ocupacao Media",
    f"{df_filtrado['taxa_ocupacao_media'].mean() * 100:.1f}%",
)
yoy_mean = df_filtrado["crescimento_yoy_medio"].dropna().mean()
col3.metric(
    "Crescimento YoY Medio",
    f"{yoy_mean * 100:+.1f}%" if yoy_mean == yoy_mean else "N/A",
)
col4.metric(
    "Prestadores Cadastur",
    f"{int(df_filtrado['total_prestadores_cadastur'].sum()):,}",
)

c1, c2 = st.columns(2)
with c1:
    top_destinos = df_filtrado.sort_values("total_passageiros", ascending=False).head(15)
    fig_pax = px.bar(
        top_destinos.sort_values("total_passageiros", ascending=True),
        x="total_passageiros",
        y="destino",
        color="regiao",
        orientation="h",
        title=f"Top 15 Destinos por Passageiros Pagos ({ano_sel})",
        labels={"total_passageiros": "Passageiros", "destino": "Destino"},
    )
    st.plotly_chart(fig_pax, use_container_width=True)

with c2:
    df_scatter = df_filtrado.dropna(subset=["taxa_ocupacao_media"]).copy()
    df_scatter["taxa_ocupacao_media"] = df_scatter["taxa_ocupacao_media"].clip(lower=0.05)
    fig_infra = px.scatter(
        df_scatter,
        x="total_prestadores_cadastur",
        y="total_passageiros",
        size="taxa_ocupacao_media",
        color="regiao",
        hover_name="destino",
        title="Fluxo Aereo vs. Infraestrutura Turistica (Cadastur)",
        labels={
            "total_prestadores_cadastur": "Prestadores Cadastur",
            "total_passageiros": "Passageiros",
        },
    )
    st.plotly_chart(fig_infra, use_container_width=True)

st.subheader("Tabela Analitica — Gold Mart")
st.dataframe(df_filtrado, use_container_width=True, hide_index=True)

st.subheader("Detalhamento de Rotas (Fato Mensal)")
st.dataframe(rotas[rotas["ano"] == ano_sel], use_container_width=True, hide_index=True)
