"""Relatorio Executivo — Brasil Turismo Lakehouse (ANAC + Cadastur + IBGE)."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

DB_PATH = Path("data/gold/turismo_lakehouse.duckdb")
SNAPSHOT_MART = Path("assets/gold/mart_destinos_ascensao.parquet")
SNAPSHOT_ROTAS = Path("assets/gold/rotas_mensais.parquet")

st.set_page_config(
    page_title="Relatorio | Brasil Turismo Lakehouse",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(
    """
    <style>
        #MainMenu, footer, [data-testid="stToolbar"] {
            visibility: hidden;
            height: 0;
        }
        .block-container {
            padding-top: 1.2rem;
            padding-bottom: 2.5rem;
            max-width: 1280px;
        }
        .report-header {
            background: #FFFFFF;
            border: 1px solid #E2E8F0;
            border-left: 6px solid #0F766E;
            padding: 1.35rem 1.6rem;
            border-radius: 10px;
            margin-bottom: 1rem;
        }
        .report-kicker {
            color: #0F766E;
            font-size: 0.78rem;
            font-weight: 700;
            text-transform: uppercase;
            letter-spacing: 0.08em;
            margin-bottom: 0.25rem;
        }
        .report-header h1 {
            color: #0F172A;
            font-size: 1.65rem;
            font-weight: 700;
            margin: 0 0 0.3rem 0;
            letter-spacing: -0.02em;
        }
        .report-header p {
            color: #475569;
            font-size: 0.92rem;
            margin: 0;
        }
        .insight-box {
            background: #F0FDFA;
            border: 1px solid #CCFBF1;
            border-left: 4px solid #0F766E;
            border-radius: 8px;
            padding: 0.95rem 1.2rem;
            margin: 0.75rem 0 1.25rem 0;
            color: #134E4A;
            font-size: 0.92rem;
            line-height: 1.55;
        }
        .section-title {
            color: #0F172A;
            font-size: 1.15rem;
            font-weight: 700;
            margin: 1.25rem 0 0.15rem 0;
            padding-bottom: 0.3rem;
            border-bottom: 2px solid #E2E8F0;
        }
        .section-caption {
            color: #64748B;
            font-size: 0.85rem;
            margin-bottom: 0.85rem;
        }
        [data-testid="stMetric"] {
            background-color: #FFFFFF;
            border: 1px solid #E2E8F0;
            border-top: 3px solid #0F766E;
            border-radius: 10px;
            padding: 0.9rem 1.1rem;
            min-height: 124px;
        }
        [data-testid="stMetricLabel"] {
            font-size: 0.78rem;
            color: #475569;
            font-weight: 700;
            text-transform: uppercase;
            letter-spacing: 0.03em;
        }
        [data-testid="stMetricValue"] {
            font-size: 1.75rem;
            color: #0F172A;
            font-weight: 700;
        }
    </style>
    """,
    unsafe_allow_html=True,
)


@st.cache_data(ttl=3600)
def load_gold_data() -> tuple[pd.DataFrame, pd.DataFrame]:
    if DB_PATH.exists():
        con = duckdb.connect(str(DB_PATH), read_only=True)
        mart_df = con.execute("SELECT * FROM main.mart_destinos_ascensao").df()
        rotas_df = con.execute(
            """
            SELECT
                f.ano,
                f.mes,
                f.empresa_sigla,
                f.origem_icao,
                f.destino_icao,
                a.municipio_nome AS destino,
                a.regiao,
                f.passageiros_pagos,
                f.taxa_ocupacao,
                f.crescimento_yoy
            FROM main.fato_fluxo_aereo_mensal AS f
            LEFT JOIN main.dim_aeroporto AS a
                ON f.destino_icao = a.codigo_icao
            """
        ).df()
        con.close()
        return mart_df, rotas_df

    if SNAPSHOT_MART.exists() and SNAPSHOT_ROTAS.exists():
        con = duckdb.connect(":memory:")
        mart_df = con.execute(f"SELECT * FROM read_parquet('{SNAPSHOT_MART.as_posix()}')").df()
        rotas_df = con.execute(f"SELECT * FROM read_parquet('{SNAPSHOT_ROTAS.as_posix()}')").df()
        con.close()
        return mart_df, rotas_df

    return pd.DataFrame(), pd.DataFrame()


def format_compact_br(value: float) -> str:
    if value >= 1_000_000:
        return f"{value / 1_000_000:.1f}M".replace(".", ",")
    if value >= 1_000:
        return f"{value / 1_000:.1f}K".replace(".", ",")
    return f"{int(value)}"


mart, rotas = load_gold_data()
if mart.empty:
    st.warning(
        "Dados Gold nao encontrados. Execute `python -m turismo_lakehouse.pipeline` "
        "e `dbt build` na pasta `dbt_project`."
    )
    st.stop()

# Sidebar
st.sidebar.header("Parametros do Relatorio")
anos = sorted(mart["ano"].unique().tolist(), reverse=True)
default_ano_idx = anos.index(2025) if 2025 in anos else 0
ano_sel = st.sidebar.selectbox("Ano de Referencia", anos, index=default_ano_idx)

regioes = ["Todas"] + sorted(mart["regiao"].dropna().unique().tolist())
regiao_sel = st.sidebar.selectbox("Regiao", regioes)

min_pax = st.sidebar.select_slider(
    "Volume minimo por destino",
    options=[0, 10_000, 100_000, 500_000, 1_000_000],
    value=10_000,
    format_func=lambda x: "Todos" if x == 0 else format_compact_br(x),
)

st.sidebar.divider()
st.sidebar.caption(
    "**Fontes Oficiais:** ANAC • Cadastur (MTur) • IBGE\n\n"
    "**Pipeline:** Polars + Pydantic + dbt Core + DuckDB"
)

# Filtros aplicados
df_ano = mart[mart["ano"] == ano_sel].copy()
if regiao_sel != "Todas":
    df_ano = df_ano[df_ano["regiao"] == regiao_sel]
df_filtrado = df_ano[df_ano["total_passageiros"] >= min_pax].copy()

rotas_filtradas = rotas[rotas["ano"] == ano_sel].copy()
if regiao_sel != "Todas" and "regiao" in rotas_filtradas.columns:
    rotas_filtradas = rotas_filtradas[rotas_filtradas["regiao"] == regiao_sel]

# Cabecalho estilo relatorio executivo
st.markdown(
    f"""
    <div class="report-header">
        <div class="report-kicker">
            Relatório Analítico • Conectividade Aérea &amp; Turismo ({ano_sel})
        </div>
        <h1>Destinos Brasileiros em Ascensão</h1>
        <p>
            Cruzamento oficial entre demanda aerea domestica (ANAC), meios de hospedagem
            regularizados (Cadastur/MTur) e base municipal (IBGE) • Regiao: <b>{regiao_sel}</b>
        </p>
    </div>
    """,
    unsafe_allow_html=True,
)

# KPIs
total_pax = float(df_filtrado["total_passageiros"].sum()) if not df_filtrado.empty else 0.0
df_occ = df_filtrado.dropna(subset=["taxa_ocupacao_media"])
if not df_occ.empty and df_occ["total_passageiros"].sum() > 0:
    occ_ponderada = (
        (df_occ["taxa_ocupacao_media"] * df_occ["total_passageiros"]).sum()
        / df_occ["total_passageiros"].sum()
    )
else:
    occ_ponderada = 0.0

yoy_valid = df_filtrado["crescimento_yoy_medio"].dropna()
yoy_medio = float(yoy_valid.mean()) if not yoy_valid.empty else None
total_cadastur = (
    int(df_filtrado["total_prestadores_cadastur"].sum()) if not df_filtrado.empty else 0
)

k1, k2, k3, k4 = st.columns(4)
k1.metric("Passageiros Pagos", format_compact_br(total_pax), f"{len(df_filtrado)} destinos")
k2.metric("Ocupação Média", f"{occ_ponderada * 100:.1f}%".replace(".", ","))
k3.metric(
    "Crescimento YoY",
    f"{yoy_medio * 100:+.1f}%".replace(".", ",") if yoy_medio is not None else "N/A",
)
k4.metric("Hospedagens Cadastur", f"{total_cadastur:,}".replace(",", "."))

# Resumo Executivo Dinamico (Principais Achados)
if not df_filtrado.empty:
    lider = df_filtrado.sort_values("total_passageiros", ascending=False).iloc[0]
    lider_share = (lider["total_passageiros"] / total_pax * 100) if total_pax > 0 else 0.0
    yoy_top_df = (
        df_filtrado[df_filtrado["total_passageiros"] >= 100_000]
        .dropna(subset=["crescimento_yoy_medio"])
        .sort_values("crescimento_yoy_medio", ascending=False)
    )
    yoy_txt = ""
    if not yoy_top_df.empty:
        top_yoy = yoy_top_df.iloc[0]
        yoy_txt = (
            f" • <b>Maior aceleração (&gt;100k pax):</b> {top_yoy['destino']} ({top_yoy['uf']}) "
            f"com <b>{top_yoy['crescimento_yoy_medio'] * 100:+.1f}%</b> YoY."
        )
    st.markdown(
        f"""
        <div class="insight-box">
            <b>Principais Achados ({ano_sel}):</b>
            <b>{lider['destino']} ({lider['uf']})</b> liderou o fluxo com
            <b>{format_compact_br(float(lider['total_passageiros']))}</b> passageiros
            ({lider_share:.1f}% do recorte) e ocupação de
            <b>{lider['taxa_ocupacao_media'] * 100:.1f}%</b>.{yoy_txt}
        </div>
        """,
        unsafe_allow_html=True,
    )

COLOR_MAP = {
    "Sudeste": "#0284C7",
    "Nordeste": "#0F766E",
    "Sul": "#6366F1",
    "Centro-Oeste": "#D97706",
    "Norte": "#10B981",
}

# Secao 1: Panorama de Demanda e Sazonalidade
st.markdown(
    '<div class="section-title">1. Panorama de Demanda &amp; Sazonalidade</div>'
    '<div class="section-caption">Principais polos de chegada e comportamento '
    "mensal das viagens domésticas.</div>",
    unsafe_allow_html=True,
)
c1, c2 = st.columns([1.15, 1])
with c1:
    with st.container(border=True):
        st.markdown(f"**Top 12 Destinos por Passageiros Pagos ({ano_sel})**")
        top_destinos = df_filtrado.sort_values("total_passageiros", ascending=False).head(12)
        fig_pax = px.bar(
            top_destinos.sort_values("total_passageiros", ascending=True),
            x="total_passageiros",
            y="destino",
            color="regiao",
            color_discrete_map=COLOR_MAP,
            orientation="h",
            text=top_destinos.sort_values("total_passageiros", ascending=True)[
                "total_passageiros"
            ].map(format_compact_br),
            labels={"total_passageiros": "Passageiros", "destino": "", "regiao": "Região"},
        )
        fig_pax.update_traces(textposition="outside", cliponaxis=False)
        fig_pax.update_yaxes(categoryorder="total ascending")
        fig_pax.update_layout(
            plot_bgcolor="rgba(0,0,0,0)",
            paper_bgcolor="rgba(0,0,0,0)",
            height=400,
            margin=dict(l=10, r=45, t=35, b=15),
            legend=dict(
                title_text="", orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0
            ),
        )
        st.plotly_chart(fig_pax, use_container_width=True)

with c2:
    with st.container(border=True):
        st.markdown(f"**Sazonalidade Mensal de Passageiros ({ano_sel})**")
        mensal = (
            rotas_filtradas.groupby("mes", as_index=False)["passageiros_pagos"]
            .sum()
            .sort_values("mes")
        )
        meses_pt = {
            1: "Jan", 2: "Fev", 3: "Mar", 4: "Abr", 5: "Mai", 6: "Jun",
            7: "Jul", 8: "Ago", 9: "Set", 10: "Out", 11: "Nov", 12: "Dez",
        }
        mensal["mes_nome"] = mensal["mes"].map(meses_pt)
        fig_mes = px.area(
            mensal,
            x="mes_nome",
            y="passageiros_pagos",
            markers=True,
            labels={"mes_nome": "Mês", "passageiros_pagos": "Passageiros"},
        )
        fig_mes.update_traces(line_color="#0F766E", fillcolor="rgba(15, 118, 110, 0.14)")
        fig_mes.update_layout(
            plot_bgcolor="rgba(0,0,0,0)",
            paper_bgcolor="rgba(0,0,0,0)",
            hovermode="x unified",
            height=400,
            margin=dict(l=10, r=20, t=35, b=15),
        )
        st.plotly_chart(fig_mes, use_container_width=True)

# Secao 2: Crescimento e Infraestrutura Turistica
st.markdown(
    '<div class="section-title">2. Ascensão de Destinos &amp; Infraestrutura Hoteleira</div>'
    '<div class="section-caption">Relação entre fluxo aéreo e oferta formal '
    "de hospedagem (Cadastur).</div>",
    unsafe_allow_html=True,
)
c3, c4 = st.columns(2)
with c3:
    with st.container(border=True):
        st.markdown("**Fluxo Aéreo vs. Hospedagens Regularizadas (Cadastur)**")
        df_scatter = df_filtrado.dropna(subset=["taxa_ocupacao_media"]).copy()
        df_scatter["ocupacao_pct"] = (df_scatter["taxa_ocupacao_media"] * 100).round(1)
        df_scatter["bubble_size"] = df_scatter["taxa_ocupacao_media"].clip(lower=0.1)
        fig_infra = px.scatter(
            df_scatter,
            x="total_prestadores_cadastur",
            y="total_passageiros",
            size="bubble_size",
            color="regiao",
            color_discrete_map=COLOR_MAP,
            hover_name="destino",
            hover_data={
                "uf": True,
                "ocupacao_pct": True,
                "bubble_size": False,
                "regiao": False,
            },
            labels={
                "total_prestadores_cadastur": "Meios de Hospedagem (Cadastur)",
                "total_passageiros": "Passageiros Pagos",
                "regiao": "Região",
                "ocupacao_pct": "Ocupação (%)",
            },
        )
        fig_infra.update_layout(
            plot_bgcolor="rgba(0,0,0,0)",
            paper_bgcolor="rgba(0,0,0,0)",
            height=390,
            margin=dict(l=10, r=20, t=35, b=15),
            legend=dict(
                title_text="", orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0
            ),
        )
        st.plotly_chart(fig_infra, use_container_width=True)

with c4:
    with st.container(border=True):
        st.markdown(f"**Maior Crescimento YoY (&gt;100k passageiros • {ano_sel})**")
        df_yoy = (
            df_filtrado[df_filtrado["total_passageiros"] >= 100_000]
            .dropna(subset=["crescimento_yoy_medio"])
            .sort_values("crescimento_yoy_medio", ascending=False)
            .head(12)
        )
        df_yoy["yoy_pct"] = (df_yoy["crescimento_yoy_medio"] * 100).round(1)
        fig_yoy = px.bar(
            df_yoy.sort_values("yoy_pct", ascending=True),
            x="yoy_pct",
            y="destino",
            color="regiao",
            color_discrete_map=COLOR_MAP,
            orientation="h",
            text=df_yoy.sort_values("yoy_pct", ascending=True)["yoy_pct"].map(
                lambda v: f"{v:+.1f}%"
            ),
            labels={"yoy_pct": "Crescimento YoY (%)", "destino": "", "regiao": "Região"},
        )
        fig_yoy.update_traces(textposition="outside", cliponaxis=False)
        fig_yoy.update_yaxes(categoryorder="total ascending")
        fig_yoy.update_layout(
            plot_bgcolor="rgba(0,0,0,0)",
            paper_bgcolor="rgba(0,0,0,0)",
            height=390,
            margin=dict(l=10, r=45, t=35, b=15),
            legend=dict(
                title_text="", orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0
            ),
        )
        st.plotly_chart(fig_yoy, use_container_width=True)

# Secao 3: Raio-X Interativo por Destino
st.markdown(
    '<div class="section-title">3. Raio-X Detalhado por Destino</div>'
    '<div class="section-caption">Selecione uma cidade para analisar evolução '
    "histórica (2023–2026) e origens conectadas.</div>",
    unsafe_allow_html=True,
)
destinos_disp = sorted(df_filtrado["destino"].dropna().unique().tolist())
if destinos_disp:
    default_dest_idx = destinos_disp.index("Recife") if "Recife" in destinos_disp else 0
    destino_sel = st.selectbox("Destino selecionado", destinos_disp, index=default_dest_idx)

    row_dest = df_filtrado[df_filtrado["destino"] == destino_sel].iloc[0]
    rotas_dest_hist = rotas[rotas["destino"] == destino_sel].copy()
    rotas_dest_ano = rotas_dest_hist[rotas_dest_hist["ano"] == ano_sel].copy()

    d1, d2, d3 = st.columns(3)
    d1.metric(
        f"Passageiros em {destino_sel} ({ano_sel})",
        format_compact_br(float(row_dest["total_passageiros"])),
    )
    occ_dest = row_dest["taxa_ocupacao_media"]
    d2.metric(
        "Ocupação Média do Destino",
        f"{occ_dest * 100:.1f}%".replace(".", ",") if occ_dest == occ_dest else "N/A",
    )
    d3.metric(
        "Hospedagens Cadastur",
        f"{int(row_dest['total_prestadores_cadastur']):,}".replace(",", "."),
    )

    dc1, dc2 = st.columns(2)
    with dc1:
        with st.container(border=True):
            st.markdown(f"**Evolução Multi-Ano — {destino_sel}**")
            hist_mensal = (
                rotas_dest_hist.groupby(["ano", "mes"], as_index=False)["passageiros_pagos"]
                .sum()
                .sort_values(["ano", "mes"])
            )
            hist_mensal["ano_str"] = hist_mensal["ano"].astype(str)
            fig_hist = px.line(
                hist_mensal,
                x="mes",
                y="passageiros_pagos",
                color="ano_str",
                markers=True,
                labels={"mes": "Mês", "passageiros_pagos": "Passageiros", "ano_str": "Ano"},
            )
            fig_hist.update_layout(
                plot_bgcolor="rgba(0,0,0,0)",
                paper_bgcolor="rgba(0,0,0,0)",
                hovermode="x unified",
                height=360,
                margin=dict(l=10, r=20, t=20, b=15),
            )
            st.plotly_chart(fig_hist, use_container_width=True)

    with dc2:
        with st.container(border=True):
            st.markdown(f"**Principais Origens &amp; Companhias ({ano_sel})**")
            icao_to_city = (
                rotas[["destino_icao", "destino"]]
                .dropna()
                .drop_duplicates("destino_icao")
                .set_index("destino_icao")["destino"]
                .to_dict()
            )
            top_origens = (
                rotas_dest_ano.groupby(["origem_icao", "empresa_sigla"], as_index=False)[
                    "passageiros_pagos"
                ]
                .sum()
                .sort_values("passageiros_pagos", ascending=False)
                .head(15)
            )
            top_origens["origem_label"] = top_origens["origem_icao"].map(
                lambda c: f"{icao_to_city.get(c, c)} ({c})" if c in icao_to_city else c
            )
            fig_orig = px.bar(
                top_origens,
                x="passageiros_pagos",
                y="origem_label",
                color="empresa_sigla",
                orientation="h",
                labels={
                    "passageiros_pagos": "Passageiros",
                    "origem_label": "Origem",
                    "empresa_sigla": "Cia Aérea",
                },
            )
            fig_orig.update_yaxes(categoryorder="total ascending")
            fig_orig.update_layout(
                plot_bgcolor="rgba(0,0,0,0)",
                paper_bgcolor="rgba(0,0,0,0)",
                height=360,
                margin=dict(l=10, r=20, t=20, b=15),
            )
            st.plotly_chart(fig_orig, use_container_width=True)

# Secao 4: Base Auditavel & Exportacao
with st.expander("📋 Base Auditável (Gold Mart) & Exportação CSV"):
    mart_view = df_filtrado[
        [
            "destino",
            "uf",
            "regiao",
            "total_passageiros",
            "taxa_ocupacao_media",
            "crescimento_yoy_medio",
            "total_prestadores_cadastur",
        ]
    ].copy()
    mart_view["taxa_ocupacao_media"] = (mart_view["taxa_ocupacao_media"] * 100).round(1)
    mart_view["crescimento_yoy_medio"] = (mart_view["crescimento_yoy_medio"] * 100).round(1)

    st.dataframe(
        mart_view,
        use_container_width=True,
        hide_index=True,
        column_config={
            "destino": st.column_config.TextColumn("Destino"),
            "uf": st.column_config.TextColumn("UF", width="small"),
            "regiao": st.column_config.TextColumn("Região"),
            "total_passageiros": st.column_config.NumberColumn("Passageiros", format="%d"),
            "taxa_ocupacao_media": st.column_config.ProgressColumn(
                "Ocupação (%)", min_value=0, max_value=100, format="%.1f%%"
            ),
            "crescimento_yoy_medio": st.column_config.NumberColumn(
                "Crescimento YoY (%)", format="%.1f%%"
            ),
            "total_prestadores_cadastur": st.column_config.NumberColumn(
                "Hospedagens Cadastur", format="%d"
            ),
        },
    )
    st.download_button(
        label="⬇️ Baixar Gold Mart filtrado (CSV)",
        data=mart_view.to_csv(index=False).encode("utf-8"),
        file_name=f"destinos_ascensao_{ano_sel}.csv",
        mime="text/csv",
    )
