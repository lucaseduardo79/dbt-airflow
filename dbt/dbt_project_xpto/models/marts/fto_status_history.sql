{{
    config(
        materialized='incremental',
        schema='dw',
        unique_key = ['sk_processo', 'sk_data_cadastro_status','sk_status_processo','sk_usuario'],
        tags=['fact','fto_hist_status_processo_crm']
    )
}}


-- Etapa 1: Prepara os dados a serem carregados (staged_data)
WITH staged_records AS (
    SELECT 
        src.extraction_date as load_date,
        src.status_history_id,
        src.record_id,
        src.created_at,
        ISNULL(cal.sk_calendar, -1) AS sk_status_create_date,
        ISNULL(st.sk_status, -1) AS sk_status,
        ISNULL(rec.sk_record, -1) AS sk_record,
        ISNULL(u.sk_user, -1) AS sk_user
    FROM {{ source('staging','stg_status_history') }} AS src
    LEFT JOIN {{ source('dw','dim_status') }} AS st 
        ON st.id = src.status_code 
    LEFT JOIN {{ source('dw','dim_record') }} AS rec 
        ON rec.record_id = src.system_record_id 
    LEFT JOIN {{ source('dw','dim_user') }} AS u  
        ON u.user_id = src.user_id 
        AND u.sk_system = 2 --system identifier
    LEFT JOIN {{ source('dw','dim_calendario') }} AS dc 
        ON dc.data = fto.dat_cadastro
)

{% if is_incremental() %}
,
dados_iniciais AS (
    SELECT
        dat_carga,
        cod_hist_status_processo_crm,
        precatorio_id_crm,
        dat_time_cadastro,
        sk_data_cadastro_status,
        sk_status_processo,
        sk_processo,
        sk_usuario
    FROM {{ this }}
)

SELECT
    novos.dat_carga,
    novos.cod_hist_status_processo_crm,
    novos.precatorio_id_crm,
    novos.dat_time_cadastro,
    novos.sk_data_cadastro_status,
    novos.sk_status_processo,
    novos.sk_processo,
    novos.sk_usuario
FROM novos_registros AS novos
LEFT JOIN dados_iniciais AS atuais
    ON novos.cod_hist_status_processo_crm = atuais.cod_hist_status_processo_crm
    AND novos.precatorio_id_crm = atuais.precatorio_id_crm
    AND novos.dat_time_cadastro = atuais.dat_time_cadastro
    AND novos.sk_status_processo = atuais.sk_status_processo
    AND novos.sk_processo = atuais.sk_processo
    AND novos.sk_usuario = atuais.sk_usuario

UNION ALL

-- Mantém os registros existentes que não serão atualizados
SELECT
    atuais.dat_carga,
    atuais.cod_hist_status_processo_crm,
    atuais.precatorio_id_crm,
    atuais.dat_time_cadastro,
    atuais.sk_data_cadastro_status,
    atuais.sk_status_processo,
    atuais.sk_processo,
    atuais.sk_usuario
FROM dados_iniciais AS atuais
WHERE NOT EXISTS (
    SELECT 1
    FROM novos_registros AS novos
    WHERE novos.cod_hist_status_processo_crm = atuais.cod_hist_status_processo_crm
    AND novos.precatorio_id_crm = atuais.precatorio_id_crm
    AND novos.dat_time_cadastro = atuais.dat_time_cadastro
    AND novos.sk_status_processo = atuais.sk_status_processo
    AND novos.sk_processo = atuais.sk_processo
    AND novos.sk_usuario = atuais.sk_usuario
)
{% else %}    
SELECT
    dat_carga,
    cod_hist_status_processo_crm,
    precatorio_id_crm,
    dat_time_cadastro,
    sk_data_cadastro_status,
    sk_status_processo,
    sk_processo,
    sk_usuario
FROM novos_registros
{% endif %}