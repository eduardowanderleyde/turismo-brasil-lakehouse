with base as (
    select
        (ano * 100 + mes) as id_tempo,
        ano,
        mes,
        empresa_sigla,
        origem_icao,
        destino_icao,
        decolagens,
        assentos_ofertados,
        passageiros_pagos,
        taxa_ocupacao
    from read_parquet('../data/silver/anac/dt=*/voos.parquet')
),

com_yoy as (
    select
        *,
        lag(passageiros_pagos) over (
            partition by empresa_sigla, origem_icao, destino_icao, mes
            order by ano
        ) as passageiros_ano_anterior
    from base
)

select
    id_tempo,
    ano,
    mes,
    empresa_sigla,
    origem_icao,
    destino_icao,
    decolagens,
    assentos_ofertados,
    passageiros_pagos,
    taxa_ocupacao,
    case
        when passageiros_ano_anterior > 0
            then round((passageiros_pagos - passageiros_ano_anterior)::double / passageiros_ano_anterior, 4)
        else null
    end as crescimento_yoy
from com_yoy
