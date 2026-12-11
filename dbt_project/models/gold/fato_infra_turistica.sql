with prestadores as (
    select
        cnpj_basico,
        categoria,
        municipio_norm,
        uf
    from read_parquet('../data/silver/cadastur/dt=*/prestadores.parquet')
)

select
    m.codigo_ibge,
    p.categoria,
    count(distinct p.cnpj_basico) as qtd_prestadores
from prestadores as p
inner join {{ ref('dim_municipio') }} as m
    on p.municipio_norm = m.municipio_norm
    and p.uf = m.uf
group by
    m.codigo_ibge,
    p.categoria
