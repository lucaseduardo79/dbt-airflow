{{
    config(
        materialized='table',
        schema='stg',
        tags=['staging_fact','fto_hist_status_processo_crm']
    )
}}

-- Inicio - Pegando as informações necessárias da base HistoricoProcessoPrecatorioStatus levando em consideração o dado mais atualizado


WITH historico_status AS (
    SELECT
        GETDATE() AS dat_extracao,
        h.id,
        h.precatorioid,
        h.usuarioid,
        h.status,
        h.datacadastro,
        h._ab_cdc_deleted_at,
        h._ab_cdc_event_serial_no  
    FROM {{ source('raw_crm', 'historico_processo_status') }} AS h
),

-- Filtrando registros válidos (não excluídos logicamente)
historico_status_filtered_data AS (
    select
        dat_extracao,
        id,
        precatorioid,
        usuarioid,
        status,
        datacadastro,
        ROW_NUMBER() OVER (PARTITION BY id ORDER BY _ab_cdc_event_serial_no DESC) AS row_num
    FROM historico_status
    WHERE _ab_cdc_deleted_at IS NULL
),

-- Selecionando apenas os registros mais recentes por ID
historico_status_latest_data AS (
    SELECT  
        dat_extracao,
        id,
        precatorioid,
        usuarioid,
        status,
        datacadastro
    FROM historico_status_filtered_data 
    WHERE row_num = 1
),

-- Fim - Pegando as informações necessárias da base HistoricoProcessoPrecatorioStatus levando em consideração o dado mais atualizado

processo_sisxpto_crm AS (

    SELECT DISTINCT
        p.id 		as cod_processo,
        p.IdBdCrm   as cod_processo_crm
    FROM {{ source('raw_xpto', 'processo') }} AS p
    where p.TipoCredito <> 4 
    and p.IdBdCrm IS NOT NULL

 )   
 
    select 
         h.dat_extracao                    
		,Isnull(h.id,-1)  					as cod_hist_status_processo_CRM
		,Isnull(h.precatorioid,-1)		    as precatorio_id_crm
        ,Isnull(pr.cod_processo,-1)         as cod_processo_sisxpto	
		,case 
			when h.usuarioid in (0,993,995,1009) then -2 
			when h.usuarioid is null then-1 
			else h.usuarioid end 			as cod_usuario_crm
		,Isnull(h.status,-1)			    as cod_status
		,cast (h.datacadastro as date)	    as dat_cadastro	
        ,h.datacadastro	                    as dat_time_cadastro				   
        	
	FROM historico_status_latest_data  as h  
	INNER JOIN 	processo_sisxpto_crm   as pr  on pr.cod_processo_crm = h.precatorioid 