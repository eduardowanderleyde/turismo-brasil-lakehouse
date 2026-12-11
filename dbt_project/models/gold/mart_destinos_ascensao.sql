with fluxo_destino as (
    select
        a.codigo_ibge,
        f.ano,
        sum(f.passageiros_pagos) as total_passageiros,
        sum(f.assentos_ofertados) as total_assentos,
        round(
            sum(f.taxa_ocupacao * f.assentos_ofertados)
            / nullif(sum(f.assentos_ofertados), 0),
            4
        ) as taxa_ocupacao_media,
        round(avg(f.crescimento_yoy), 4) as crescimento_yoy_medio
    from {{ ref('fato_fluxo_aereo_mensal') }} as f
    inner join {{ ref('dim_aeroporto') }} as a
        on f.destino_icao = a.codigo_icao
    group by
        a.codigo_ibge,
        f.ano
),

infra_municipio as (
    select
        codigo_ibge,
        sum(qtd_prestadores) as total_prestadores_cadastur,
        sum(case when categoria = 'hospedagem' then qtd_prestadores else 0 end) as qtd_hospedagens
    from {{ ref('fato_infra_turistica') }}
    group by codigo_ibge
)

select
    m.codigo_ibge,
    m.municipio_nome as destino,
    m.uf,
    m.regiao,
    fl.ano,
    fl.total_passageiros,
    fl.total_assentos,
    fl.taxa_ocupacao_media,
    fl.crescimento_yoy_medio,
    coalesce(inf.total_prestadores_cadastur, 0) as total_prestadores_cadastur,
    coalesce(inf.qtd_hospedagens, 0) as qtd_hospedagens
from fluxo_destino as fl
inner join {{ ref('dim_municipio') }} as m
    on fl.codigo_ibge = m.codigo_ibge
left join infra_municipio as inf
    on fl.codigo_ibge = inf.codigo_ibge
order by
    fl.ano desc,
    fl.total_passageiros desc
