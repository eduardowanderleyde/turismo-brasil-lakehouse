select distinct
    s.codigo_icao,
    s.nome_aeroporto,
    s.codigo_ibge,
    m.municipio_nome,
    m.uf,
    m.regiao
from {{ ref('seed_aeroporto_municipio') }} as s
left join {{ ref('dim_municipio') }} as m
    on s.codigo_ibge = m.codigo_ibge
