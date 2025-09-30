{{
    config(
        materialized='incremental', 
        unique_key='sk_pessoa',
        schema = 'dw' , 
        tags=['dimension','fto_processo_integrado_rpa']
    )
}}

-- Etapa 1: Prepara os dados a serem carregados (staged_data)
WITH staged_data AS (
    SELECT
        cod_pessoa_sisxpto, -- Identificador da pessoa no sistema SISxpto
        cod_pessoa_crm, -- Identificador da pessoa no sistema CRM
        nome,-- Nome ou descrição da pessoa
        num_documento, -- Documento da pessoa (CPF/CNPJ)
        data_nascimento, -- Data de nascimento
        idade, -- Idade calculada
        sexo, -- Sexo (M/F)
        EstadoCivil, -- Estado civil
        tipo_pessoa, -- Tipo de pessoa (Física/Jurídica)
        GETDATE() AS data_carga, -- Data e hora da carga atual
        MD5( -- Calcula um hash dos campos importantes para rastrear mudanças
            COALESCE(CAST(cod_pessoa_sisxpto AS VARCHAR), '') ||
            COALESCE(CAST(cod_pessoa_crm AS VARCHAR), '') ||
            COALESCE(CAST(nome AS VARCHAR), '') ||
            COALESCE(CAST(num_documento AS VARCHAR), '') ||
            COALESCE(CAST(data_nascimento AS VARCHAR), '') ||
            COALESCE(CAST(idade AS VARCHAR), '') ||
            COALESCE(CAST(sexo AS VARCHAR), '') ||
            COALESCE(CAST(EstadoCivil AS VARCHAR), '') ||
            COALESCE(CAST(tipo_pessoa AS VARCHAR), '')
        ) AS hash_existente
    FROM {{ source('staging','stg_pessoa') }} -- Refere-se à tabela staging 'stg_pessoa'
),

-- Etapa 2: Une os dados de staging com os dados já carregados no destino (merged_data)
merged_data AS (
    {% if is_incremental() %}
    -- Incremental: compara com os dados já carregados
    SELECT
        target.sk_pessoa AS sk_pessoa,   -- SK existente
        target.hash_existente AS target_hash,
        staged.hash_existente AS source_hash,
        staged.cod_pessoa_sisxpto,
        staged.cod_pessoa_crm,
        staged.nome,
        staged.num_documento,
        staged.data_nascimento,
        staged.idade,
        staged.sexo,
        staged.EstadoCivil,
        staged.tipo_pessoa,
        staged.data_carga
    FROM {{ this }} AS target
    FULL OUTER JOIN staged_data AS staged
    ON target.cod_pessoa_sisxpto = staged.cod_pessoa_sisxpto
    {% else %}
    -- Carga inicial: apenas dados de staging
    SELECT
        CAST(NULL AS BIGINT) AS sk_pessoa,  -- Tipo explícito para SK
        CAST(NULL AS TEXT) AS target_hash,  -- Tipo explícito para hash
        staged.hash_existente AS source_hash,
        staged.cod_pessoa_sisxpto,
        staged.cod_pessoa_crm,
        staged.nome,
        staged.num_documento,
        staged.data_nascimento,
        staged.idade,
        staged.sexo,
        staged.EstadoCivil,
        staged.tipo_pessoa,
        staged.data_carga
    FROM staged_data AS staged
    {% endif %}
)

-- Etapa 3: Seleção final com upsert (inserção ou atualização de registros)
SELECT
    -- Geração da chave substituta para novos registros
    COALESCE(
        sk_pessoa,
        ROW_NUMBER() OVER (ORDER BY COALESCE(cod_pessoa_sisxpto, sk_pessoa))
    ) AS sk_pessoa,
    cod_pessoa_sisxpto,
    cod_pessoa_crm,
    nome,
    num_documento,
    data_nascimento,
    idade,
    sexo,
    EstadoCivil,
    tipo_pessoa,
    -- Sempre usa o hash mais recente
    COALESCE(source_hash, target_hash) AS hash_existente,
    -- Usa a data mais recente
    COALESCE( data_carga, GETDATE() ) AS data_carga
FROM merged_data
WHERE 
    -- Atualiza ou insere registros com mudanças ou novos
    (source_hash IS DISTINCT FROM target_hash OR sk_pessoa IS NULL)
