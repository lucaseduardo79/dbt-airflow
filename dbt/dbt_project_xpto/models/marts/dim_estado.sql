{{
    config(
        materialized='table', 
        unique_key='sk_estado',
        schema='dw', 
        tags=['dimension','fto_processo_integrado_rpa'] 
    )
}}

with estados as (
    select
        id_estado as sk_estado,
        UF,
        lower(nome) as nome,  -- Converte o nome para minúsculo
        initcap(nome) as nome_formatado  -- Coloca a primeira letra maiúscula
    from {{ source('staging', 'stg_estado') }} -- Referência ao arquivo seed stg_estado
),
-- Garantir que sempre exista o "não informado"
dim_estado_completo as (
    select * from estados
    union all
    select -1, 'NI', 'nao informado', 'Não informado'  -- Adiciona o "não informado"
)

select * from dim_estado_completo