{{
    config(
        materialized='table',
        schema='stg',
        tags=['staging_dim','fto_processo_integrado_rpa','stg_ods_contatos_leads_para_campanha']
    )
}}

WITH base AS (
    
    SELECT   
        id,            
        IdBdCrm,
        nome,
        cpf,
        cnpj,  
        DataNascimento,
        NomeDaMae,     
        sexo,
        EstadoCivil, 
        RegimeComunhao,
        TipoPessoa,
        UsuarioHunter_Id ,                                                          
        BlockedList,
        datacadastro,
        _ab_cdc_deleted_at,
        _ab_cdc_event_serial_no   
    FROM  {{ source('raw_xpto', 'pessoa') }} 
    WHERE ativo = true

),

-- Filtrando registros válidos (não excluídos logicamente)
filtered_data AS (
    SELECT
        id,            
        IdBdCrm,
        nome,
        cpf,
        cnpj,  
        DataNascimento,
        NomeDaMae,     
        sexo,
        EstadoCivil, 
        RegimeComunhao,
        TipoPessoa,
        UsuarioHunter_Id,                                                         
        BlockedList,
        datacadastro,
        ROW_NUMBER() OVER (PARTITION BY id ORDER BY _ab_cdc_event_serial_no DESC) AS row_num
    FROM base 
    WHERE _ab_cdc_deleted_at IS NULL
),

-- Selecionando apenas os registros mais recentes por ID
latest_data AS (
    SELECT
        id                                                                    AS cod_pessoa_sisxpto,
        ISNULL(IdBdCrm,-1)						                              AS cod_pessoa_crm,  
        UPPER(ISNULL(nome,'Não Informado'))                                   AS nome,  
        COALESCE(cpf,cnpj,'Não Informado')                                    AS num_documento,  
        cast (DataNascimento as date)                                         AS data_nascimento, 
        cast (datacadastro as date)                                           AS data_cadastro_cliente,  
        NomeDaMae                                                             AS nome_da_mae,
        case   
            when DataNascimento is null then -1   
            when EXTRACT(MONTH FROM DataNascimento) > EXTRACT(MONTH FROM getdate()) then (datediff(year,DataNascimento,getdate()) - 1)  
        else datediff(year,DataNascimento,getdate())  
        end                   										            AS idade,  
        case   
            when sexo is null           then 'Não Informado'  
            when sexo = 0               then 'Não Definido'  
            when sexo = 1               then 'Masculino'  
            when sexo = 2               then 'Feminino'  
        end                                                                      AS sexo,  
        case   
            when EstadoCivil = 0            			  then 'Solteiro'  
            when EstadoCivil = 1 and RegimeComunhao = 0   then 'Casado com Regime de Comunhão Universal'  
            when EstadoCivil = 1 and RegimeComunhao = 1   then 'Casado com Regime de Comunhão Parcial de Bens'  
            when EstadoCivil = 1 and RegimeComunhao = 2   then 'Casado com Regime de Separação de Bens'  
            when ( EstadoCivil = 1 and 
                    ( RegimeComunhao not in (0, 1, 2) or   
                      RegimeComunhao is null)  
                    )										then 'Casado (Regime de Bens não Informado)'  
            when EstadoCivil = 1 and RegimeComunhao is null then 'Casado'  
            when EstadoCivil = 2							then 'Divorciado'  
            when EstadoCivil = 3							then 'Viúvo'  
            when EstadoCivil = 4							then 'Separado'  
        else 'Não Informado'   
        end										                                   AS EstadoCivil,
        case TipoPessoa
                    when 1 then 'PJ' 
                    when 0 then 'PF'
                    else 'NI' end                                                  AS tipo_pessoa,
        case when UsuarioHunter_Id is not null then 1 else 0 end                   AS flag_negociador_atribuido,
    UsuarioHunter_Id                                                               AS cod_negociador_atribuido,
    BlockedList									                                   AS flag_com_bloqueio

    FROM filtered_data
    WHERE row_num = 1
)

-- Retornando apenas os campos desejados
SELECT
      cod_pessoa_sisxpto,
      cod_pessoa_crm,  
      data_cadastro_cliente,
      nome,  
      num_documento,  
      data_nascimento,  
      nome_da_mae,
      idade,  
	  sexo,  
      EstadoCivil,
      tipo_pessoa ,
      flag_negociador_atribuido,
      cod_negociador_atribuido,
      flag_com_bloqueio	 
FROM latest_data
