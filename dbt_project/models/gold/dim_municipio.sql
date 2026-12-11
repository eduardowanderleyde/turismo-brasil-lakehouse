select distinct
    codigo_ibge,
    municipio_nome,
    municipio_norm,
    uf,
    regiao
from read_parquet('../data/silver/ibge/dt=*/municipios.parquet')
