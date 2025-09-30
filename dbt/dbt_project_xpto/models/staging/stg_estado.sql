{{
    config(
        materialized='table',
        schema='stg',
        tags=['staging_dim','fto_processo_integrado_rpa']
    )
}}

with estado as (
    select        
       id_estado
      ,uf
      ,nome
      ,nome_formatado    
    from {{ source('raw_seeds', 'estado') }} -- Referência ao arquivo seed 
)

select * from estado