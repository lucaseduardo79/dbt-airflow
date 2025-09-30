{{
    config(
        materialized='table',
        schema='stg',
        tags=['staging_dim','fto_processo_integrado_rpa','fto_hist_status_processo_crm','fto_processos']
    )
}}

-- Inicio - Pegando as informações necessárias da base usuario sisxpto levando em consideração o dado mais atualizado

WITH base_sisxpto AS (
    SELECT 
    	 p.id												
  	 	,p.nome		
   		,p.email			
   		,p.ativo
   		,p.login
        ,p.datacadastro as data_cadastro 
   		,_ab_cdc_event_serial_no
   		,_ab_cdc_deleted_at
     FROM  {{ source('raw_xpto', 'usuario') }} as p 
    
),

-- Filtrando registros válidos (não excluídos logicamente)
filtered_data_sisxpto AS (
    SELECT
    	id												
   		,nome		
   		,email			
   		,ativo
   		,login
        ,data_cadastro
        ,ROW_NUMBER() OVER (PARTITION BY id ORDER BY _ab_cdc_event_serial_no DESC) AS row_num
    FROM base_sisxpto
    WHERE _ab_cdc_deleted_at IS NULL
),

-- Selecionando apenas os registros mais recentes por ID
latest_data_sisxpto AS (
    SELECT
    	f.id as cod_usuario												
   		,f.nome		
   		,f.email			
   		,f.login
        ,f.data_cadastro
   		,case when f.ativo = 1 then 'Sim' else 'Não' end	as dsc_ativo 
		,'N/A' AS permite_parceria
		,'N/A' AS permite_distribuir
        ,'sisxpto' as sistema
    FROM filtered_data_sisxpto f
    WHERE f.row_num = 1
),

-- Fim - Pegando as informações necessárias da base usuario sisxpto levando em consideração o dado mais atualizado

-- Início - Pegando as informações necessárias da base usuario uscrm levando em consideração o dado mais atualizado

base_uscrm AS (
    SELECT 
        u.id,
        u.nome,
        u.email,
        u.datacadastro AS data_cadastro,
        u.bloqueado,
        u.permiteparceria,
        u.permitedistribuir,
        u._ab_cdc_event_serial_no,
        u._ab_cdc_deleted_at
    FROM {{ source('raw_uscrm', 'usuario') }} AS u
),

-- Filtrando registros válidos (não excluídos logicamente)
filtered_data_uscrm AS (
    SELECT
        id,
        nome,
        email,
        data_cadastro,
        bloqueado,
        permiteparceria,
        permitedistribuir,
        ROW_NUMBER() OVER (PARTITION BY id ORDER BY _ab_cdc_event_serial_no DESC) AS row_num
    FROM base_uscrm
    WHERE _ab_cdc_deleted_at IS NULL
),



-- Selecionando apenas os registros mais recentes por ID
latest_data_uscrm AS (
    SELECT
        f.id AS cod_usuario,
        f.nome,
        f.email,
        'N/A' AS login,
        f.data_cadastro,
		case when f.bloqueado = 1 then 'Sim' else 'Não' end AS dsc_ativo,
		case when f.permiteparceria = 1 then 'Sim' else 'Não' end AS permite_parceria,
		case when f.permitedistribuir = 1 then 'Sim' else 'Não' end AS permite_distribuir,
		'crm' as sistema
    FROM filtered_data_uscrm as f
    WHERE f.row_num = 1
)


-- Fim - Pegando as informações necessárias da base usuario uscrm levando em consideração o dado mais atualizado


-- Retornando apenas os campos desejados

SELECT
    	cod_usuario												
   		,nome		
   		,email			
   		,login
        ,data_cadastro
   		,dsc_ativo 
        ,permite_parceria
		,permite_distribuir
		,sistema
FROM latest_data_sisxpto

union

SELECT
    	cod_usuario												
   		,nome		
   		,email			
   		,login
        ,data_cadastro
   		,dsc_ativo 
		,permite_parceria
		,permite_distribuir
		,sistema
FROM latest_data_uscrm