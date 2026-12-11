with periodos as (
    select distinct
        ano,
        mes
    from read_parquet('../data/silver/anac/dt=*/voos.parquet')
)

select
    (ano * 100 + mes) as id_tempo,
    ano,
    mes,
    ((mes - 1) / 3 + 1)::int as trimestre,
    case
        when mes in (1, 2, 7, 12) then true
        else false
    end as eh_alta_temporada
from periodos
