{{
    config(
        materialized='table', 
        unique_key='sk_sistema',
        schema='dw', 
        tags=['dimension','fto_processo_integrado_rpa'] 
    )
}}

with sistema as (
    select
        cod_sistema as sk_sistema,
        cod_sistema,
        descricao
    from {{ source('staging', 'stg_sistema') }} -- Referência ao arquivo seed stg_sistema
),
-- Garantir que sempre exista o "não informado"
dim_sistema_completo as (
    select * from sistema
    union all
    select -1, -1, 'Não Informado'  -- Adiciona o "não informado"
)

select * from dim_sistema_completo