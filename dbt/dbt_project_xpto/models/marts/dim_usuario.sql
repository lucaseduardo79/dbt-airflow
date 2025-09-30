-- Define o modelo como incremental para processar apenas novos ou alterados dados
{{
    config(
        materialized='incremental',
        unique_key='sk_usuario',
        schema='dw', 
        tags=['dimension','fto_processo_integrado_rpa']
    )
}}

-- Dados de staging
WITH staged_data AS (
    SELECT
    	 u.cod_usuario												
   		,u.nome		
   		,u.email			
   		,u.login
        ,u.data_cadastro
   		,u.dsc_ativo 
        ,u.permite_parceria
        ,u.permite_distribuir
        ,ISNULL(s.sk_sistema, -1) as sk_sistema
        ,GETDATE() AS data_carga -- Data e hora da carga atual
        ,MD5( -- Calcula um hash dos campos importantes para rastrear mudanças
            COALESCE(CAST(u.nome AS VARCHAR), '') ||
            COALESCE(CAST(u.email AS VARCHAR), '') ||
            COALESCE(CAST(u.login AS VARCHAR), '') ||
            COALESCE(CAST(u.dsc_ativo AS VARCHAR), '') ||
            COALESCE(CAST(u.data_cadastro AS VARCHAR), '') ||
            COALESCE(CAST(u.permite_parceria AS VARCHAR), '') ||
            COALESCE(CAST(u.permite_distribuir AS VARCHAR), '') ||
            COALESCE(CAST(s.sk_sistema AS VARCHAR), '') 
        ) AS hash_existente
    FROM {{ source('staging', 'stg_usuario') }} u -- Refere-se à tabela staging 'stg_tribunal'
    LEFT JOIN {{ source('dw', 'dim_sistema') }} s on s.descricao = u.sistema
),

merged_data AS (
    {% if is_incremental() %}
    -- Incremental: compara com os dados já carregados
    SELECT
        target.sk_usuario AS sk_usuario, -- SK existente
        target.hash_existente AS target_hash,
        staged.hash_existente AS source_hash,
        staged.cod_usuario,
        staged.nome,
        staged.email,
        staged.login,
        staged.data_cadastro,
        staged.dsc_ativo,
        staged.permite_parceria,
        staged.permite_distribuir,
        staged.sk_sistema,
        staged.data_carga
    FROM {{ this }} AS target
    FULL OUTER JOIN staged_data AS staged
    ON target.cod_usuario = staged.cod_usuario and target.sk_sistema = staged.sk_sistema
    {% else %}
    -- Carga inicial: apenas dados de staging
    SELECT
        CAST(NULL AS BIGINT)    AS sk_usuario,   -- Tipo explícito para SK
        CAST(NULL AS TEXT)      AS target_hash,   -- Tipo explícito para hash
        staged.hash_existente   AS source_hash,
        staged.cod_usuario,
        staged.nome,
        staged.email,
        staged.login,
        staged.data_cadastro,
        staged.dsc_ativo,
        staged.permite_parceria,
        staged.permite_distribuir,
        staged.sk_sistema,
        staged.data_carga
    FROM staged_data AS staged
    {% endif %}
)

SELECT
    -- Geração da chave substituta para novos registros
    COALESCE(
        sk_usuario,
        ROW_NUMBER() OVER (ORDER BY COALESCE(cod_usuario, sk_usuario))
    ) AS sk_usuario,
    cod_usuario,
    nome,
    email,
    login,
    data_cadastro,
    dsc_ativo,
    permite_parceria,
    permite_distribuir,
    sk_sistema,
    -- Sempre usa o hash mais recente
    COALESCE(source_hash, target_hash) AS hash_existente,
    -- Usa a data mais recente
    COALESCE(data_carga, GETDATE()) AS data_carga
FROM merged_data
WHERE 
    -- Atualiza ou insere registros com mudanças ou novos
    (source_hash IS DISTINCT FROM target_hash OR sk_usuario IS NULL)

