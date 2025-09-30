{{
    config(
        materialized='table',
        schema='stg',
        tags=['staging_dim','fto_processo_integrado_rpa']
    )
}}

with sistema as (
    select        
       id as cod_sistema
      ,descricao    
    from {{ source('raw_seeds', 'sistema') }} -- Referência ao arquivo seed 
)

select * from sistema