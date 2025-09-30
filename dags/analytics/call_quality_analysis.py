import os
from typing import TypedDict, Dict, Union, Callable, Tuple
from typing_extensions import Annotated
from langgraph.graph import StateGraph, END
from langchain.prompts import PromptTemplate
from langchain_openai import ChatOpenAI
from langchain.schema import HumanMessage
from langchain_core.runnables.graph import MermaidDrawMethod
from IPython.display import display, Image
import json
import re
import boto3

from botocore.exceptions import ClientError

#from dotenv import load_dotenv

import pandas as pd
import logging

import requests
import numpy as np
from unidecode import unidecode

from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.hooks.base import BaseHook
from datetime import datetime

# Importações para manipulação de sistema e tipos
# Importações do LangGraph para criação do grafo de estado
# Importações do LangChain para prompts, modelos de linguagem e mensagens
# Importação para visualização do grafo
# Importações para exibição no Jupyter
# Importação para carregar variáveis de ambiente

# Carregar variáveis de ambiente
#load_dotenv()

# Configurar a chave da API do OpenAI
#os.environ["OPENAI_API_KEY"] = os.getenv('OPENAI_API_KEY')
try:
    os.environ["OPENAI_API_KEY"] = Variable.get("OPENAI_API_KEY")
except Exception as e:
    logging.error(f"Erro ao carregar variável OPENAI_API_KEY: {e}")
    raise

try:
   bucket = Variable.get("bucket")
except Exception as e:
    logging.error(f"Erro ao carregar variável bucket: {e}")
    raise

try:
   DB_NAME = Variable.get("db")
except Exception as e:
    logging.error(f"Erro ao carregar variável DB_NAME: {e}")
    raise

try:
   connection = BaseHook.get_connection("aws_default")
except Exception as e:
    logging.error(f"Erro ao carregar variável connection: {e}")
    raise



# Define o novo estado do LangGraph
class FullState(TypedDict):
    dados_redshift: Annotated[dict, "union"]
    transcricao_json: dict
    transcricao: Annotated[str, "union"]
    resultado: dict
    campos_sistemicos: dict  
    tentativas_registros: int  # ajuda no type-checking e clareza  
       
llm = ChatOpenAI(model="gpt-4o", temperature=0)

FORMULARIO_ATIVO = [
    ("abertura", "O Agente tem a tolerância de até 4 segundos para iniciar o atendimento por ligação."),
    ("etica", "Significa conduzir o atendimento de forma profissional, respeitosa e imparcial, seguindo normas de conduta e tratando o cliente com dignidade. Envolve ser transparente, honesto e manter um comportamento adequado, garantindo que todas as interações sejam baseadas em princípios de respeito, confidencialidade e integridade."),
    ("informacao", "Significa fornecer dados imprecisos, errados ou insuficientes, que não atendem às necessidades ou expectativas do cliente, comprometendo a clareza e a confiabilidade da comunicação. Isso pode gerar confusão ou frustração, afetando a qualidade do atendimento."),
    ("foco_nulo", "Atendimentos em que não for identificado nenhuma tentativa de argumentação nos casos em que o cliente recusar receber uma proposta de antecipação para seu precatório."),
    ("lgpd", "O colaborador deverá informar ao cliente o link do site onde está disponibilizada a Política de Proteção de Dados da xpto, sempre que o lead for direcionado ao setor Comercial."),
    ("simpatia", "Refere-se à capacidade do agente de iniciar o atendimento de forma clara, profissional e com uma postura positiva. Isso envolve uma saudação calorosa e a apresentação de si mesmo de maneira confiável, demonstrando entusiasmo e empatia. A energia positiva e a simpatia ajudam a criar uma conexão imediata com o cliente, tornando a interação mais agradável e promovendo um ambiente de comunicação eficaz e acolhedor."),
    ("personalizacao", "Chamar o cliente pelo nome gera proximidade/conexão, Após a identificação, durante o atendimento devemos chamar o cliente pelo nome ao menos mais uma vez, também devemos estar atentos a forma como o cliente nos pede tratamento, ou seja, se ele se apresentar como 'doutor', 'senhor', 'dona'. Vamos chama-lo/trata-lo da maneira com a qual ele se apresentou."),
    ("objetivo", "O agente comunica imediatamente e de maneira concisa o motivo da ligação ou interação, evitando ambiguidades. Isso ajuda o cliente a entender rapidamente o objetivo do atendimento, criando um ambiente de comunicação eficiente e transparente."),
    ("identificacao", "O agente realiza a identificação do titular ou responsável de maneira clara eeficiente logo no início doatendimento, garantindoque os dados sejam confirmados de forma precisa. Ele solicita as informaçõesnecessárias de maneira cortês e profissional, sempre respeitando as normas desegurança e privacidade. O agente também verifica se a pessoa com quem estáfalando é o titular da conta ou responsável autorizado."),
    ("perguntas", "O agente deve fazer perguntas estratégicas para identificar e compreender as necessidades e expectativas do cliente, garantindo uma solução mais eficaz e personalizada."),
    ("escuta", "O agente deve demonstrar habilidade em entender e escutar ativamente a solicitação do cliente, prestando total atenção ao que está sendo exposto. Captando tanto os detalhes explícitos quanto as necessidades implícitas. Durante a conversa, deve-se evitar interrupções desnecessárias, permitindo que o cliente se expresse completamente. As respostas precisam ser transmitidas de maneira focada e pertinente, refletindo o entendimento da situação."),
    ("contato_secundario", "Sempre que um Lead for direcionado ao setor Comercial, é obrigatória a tentativa de confirmação de um segundo telefone e e-mail. Isso significa que o atendente deve perguntar explicitamente se o cliente possui outro número ou outro e-mail de contato, mesmo que o cliente opte por não fornecer. Caso o cliente informe novos dados, esses devem ser registrados no sistema. Se o cliente estiver apressado e indicar que não pode continuar a ligação, essa exceção pode ser considerada. O atendimento será considerado CONFORME se houver evidência clara de que o atendente perguntou sobre outros meios de contato, mesmo que o cliente não os forneça."),
    ("urgencia", "Ter senso de urgência envolve agir com agilidade e foco, garantindo que o cliente sinta que sua demanda é importante e que está sendo tratada com a devida prioridade."),
    ("contorno_objecao", "Contornar objeções deforma assertiva é a habilidade de responder às dúvidas ou resistências do cliente de maneira clara, confiante e respeitosa, sem ser agressivo ou evasivo."),
    ("ausencia", "Se o agente se ausentar, é necessário informar ao cliente previamente e agradecer por ter aguardado após a retomada do atendimento"),
    ("empatia", "Demonstra compreensão e interesse nas necessidades do cliente."),
    ("linguagem", "Refere-se ao uso repetitivo de expressões desnecessárias, como 'tipo', 'né', 'então' ou outros termos que não agregam valor à comunicação, comprometendo a clareza e a objetividade do discurso. Além disso, envolve o uso incorreto do gerúndio, quando este é empregado de forma excessiva ou inadequada, como em frases que indicam ações simultâneas ou indefinidas de maneira imprecisa, por exemplo: 'estou fazendo a verificação para resolver isso' em vez de 'vou verificar isso'. Isso pode prejudicar a comunicação e causar uma impressão de falta de profissionalismo e clareza."),
    ("postura", "Comportamento do agente de manter uma atitude cordial, entusiástica e envolvente durante a interação, criando uma experiência positiva e dinâmica para o cliente."),
    ("clareza", "Linguagem acessível, sem jargões."),
    ("fechamento", "A finalização do atendimento é também um momento em que podemos fidelizar nosso cliente, portanto é importante fechar com chave de ouro. Finalize com simpatia e cordialidade, ao cliente que não deseja negociar no momento lembre-se de indicar nossos canais de atendimento e comunicação para um novocontato no futuro. E claro, o cliente que irá seguir para o comercial viaWhatsApp, precisa ser orientado que precisa responder nossa primeira mensagempara que seja possível darmos continuidade.")
]

PONTUACAO_ATIVO = {
    "abertura": 2,
    "etica": 0,
    "informacao": 0,
    "foco_nulo": 0,
    "lgpd": 0,
    "simpatia": 7,
    "personalizacao": 5,
    "objetivo": 7,
    "identificacao": 5,
    "perguntas": 5,
    "escuta": 8,
    "contato_secundario": 5,
    "urgencia": 5,
    "contorno_objecao": 8,
    "ausencia": 4,
    "empatia": 5,
    "linguagem": 5,
    "postura": 7,
    "clareza": 7,
    "fechamento": 5
}


FORMULARIO_RECEPTIVO = [
    ("abertura", "O Agente tem a tolerância de até 4 segundos para iniciar o atendimento por ligação."),
    ("etica", "Significa conduzir o atendimento de forma profissional, respeitosa e imparcial, seguindo normas de conduta e tratando o cliente com dignidade. Envolve ser transparente, honesto e manter um comportamento adequado, garantindo que todas as interações sejam baseadas em princípios de respeito, confidencialidade e integridade."),
    ("informacao", "Significa fornecer dados imprecisos, errados ou insuficientes, que não atendem às necessidades ou expectativas do cliente, comprometendo a clareza e a confiabilidade da comunicação. Isso pode gerar confusão ou frustração, afetando a qualidade do atendimento."),
    ("foco_nulo", "Atendimentos em que não for identificado nenhuma tentativa de argumentação nos casos em que o cliente recusar receber uma proposta de antecipação para seu precatório."),
    ("lgpd", "O colaborador deverá informar ao cliente o link do site onde está disponibilizada a Política de Proteção de Dados da xpto, sempre que o lead for direcionado ao setor Comercial."),
    ("simpatia", "Refere-se à capacidade do agente de iniciar o atendimento de forma clara, profissional e com uma postura positiva. Isso envolve uma saudação calorosa e a apresentação de si mesmo de maneira confiável, demonstrando entusiasmo e empatia. A energia positiva e a simpatia ajudam a criar uma conexão imediata com o cliente, tornando a interação mais agradável e promovendo um ambiente de comunicação eficaz e acolhedor."),
    ("personalizacao", "Chamar o cliente pelo nome gera proximidade/conexão, Após a identificação, durante o atendimento devemos chamar o cliente pelo nome ao menos mais uma vez, também devemos estar atentos a forma como o cliente nos pede tratamento, ou seja, se ele se apresentar como 'doutor', 'senhor', 'dona'. Vamos chama-lo/trata-lo da maneira com a qual ele se apresentou."),
    ("identificacao", "O agente realiza a identificação do titular ou responsável de maneira clara eeficiente logo no início doatendimento, garantindoque os dados sejam confirmados de forma precisa. Ele solicita as informaçõesnecessárias de maneira cortês e profissional, sempre respeitando as normas desegurança e privacidade. O agente também verifica se a pessoa com quem estáfalando é o titular da conta ou responsável autorizado."),
    ("escuta", "O agente deve demonstrar habilidade em entender e escutar ativamente a solicitação do cliente, prestando total atenção ao que está sendo exposto. Captando tanto os detalhes explícitos quanto as necessidades implícitas. Durante a conversa, deve-se evitar interrupções desnecessárias, permitindo que o cliente se expresse completamente. As respostas precisam ser transmitidas de maneira focada e pertinente, refletindo o entendimento da situação."),
    ("contato_secundario", "Sempre que um Lead for direcionado ao setor Comercial, é obrigatória a tentativa de confirmação de um segundo telefone e e-mail. Isso significa que o atendente deve perguntar explicitamente se o cliente possui outro número ou outro e-mail de contato, mesmo que o cliente opte por não fornecer. Caso o cliente informe novos dados, esses devem ser registrados no sistema. Se o cliente estiver apressado e indicar que não pode continuar a ligação, essa exceção pode ser considerada. O atendimento será considerado CONFORME se houver evidência clara de que o atendente perguntou sobre outros meios de contato, mesmo que o cliente não os forneça."),
    ("urgencia", "Ter senso de urgência envolve agir com agilidade e foco, garantindo que o cliente sinta que sua demanda é importante e que está sendo tratada com a devida prioridade."),
    ("contorno_objecao", "Contornar objeções deforma assertiva é a habilidade de responder às dúvidas ou resistências do cliente de maneira clara, confiante e respeitosa, sem ser agressivo ou evasivo."),
    ("ausencia", "Se o agente se ausentar, é necessário informar ao cliente previamente e agradecer por ter aguardado após a retomada do atendimento"),
    ("empatia", "Demonstra compreensão e interesse nas necessidades do cliente. Quando o cliente compartilha informações relevantes, explica o motivo do contato ou expressa insatisfação, é essencial mostrar que compreendemos sua situação e que reconhecemos quando a experiência dele não atendeu às expectativas. Isso transmite o cuidado e o compromisso em resolver a questão de forma satisfatória."),
    ("linguagem", "Refere-se ao uso repetitivo de expressões desnecessárias, como 'tipo', 'né', 'então' ou outros termos que não agregam valor à comunicação, comprometendo a clareza e a objetividade do discurso. Além disso, envolve o uso incorreto do gerúndio, quando este é empregado de forma excessiva ou inadequada, como em frases que indicam ações simultâneas ou indefinidas de maneira imprecisa, por exemplo: 'estou fazendo a verificação para resolver isso' em vez de 'vou verificar isso'. Isso pode prejudicar a comunicação e causar uma impressão de falta de profissionalismo e clareza."),
    ("postura", "Comportamento do agente de manter uma atitude cordial, entusiástica e envolvente durante a interação, criando uma experiência positiva e dinâmica para o cliente."),
    ("tom_de_voz","O agente deve se comunicar com tom de voz adequado. Tom amigável, profissional, empático."),
    ("pausa","É importante aguardar as pausas naturais na fala do cliente para inserir sua argumentação ou resposta. Interromper ou falar simultaneamente com o cliente pode prejudicar a comunicação e afetar a qualidade do atendimento."),
    ("clareza", "Linguagem acessível, sem jargões."),
    ("fechamento", "A finalização do atendimento é também um momento em que podemos fidelizar nosso cliente, portanto é importante fechar com chave de ouro. Finalize com simpatia e cordialidade, ao cliente que não deseja negociar no momento lembre-se de indicar nossos canais de atendimento e comunicação para um novocontato no futuro. E claro, o cliente que irá seguir para o comercial viaWhatsApp, precisa ser orientado que precisa responder nossa primeira mensagempara que seja possível darmos continuidade.")
]


PONTUACAO_RECEPTIVO = {
    "abertura": 2,
    "etica": 0,
    "informacao": 0,
    "foco_nulo": 0,
    "lgpd": 0,
    "simpatia": 7,
    "personalizacao":7,
    "identificacao": 5,
    "escuta": 7,
    "contato_secundario": 5,
    "urgencia": 10,
    "contorno_objecao": 7,
    "ausencia": 2,
    "empatia": 5,
    "linguagem": 2,
    "postura": 7,
    "tom_de_voz": 8,
    "pausa": 7,
    "clareza": 4,
    "fechamento": 5
}

def obter_formulario_e_pontuacao(discador: str):
    if discador.upper() == "RECEPTIVO":
        return FORMULARIO_RECEPTIVO, PONTUACAO_RECEPTIVO
    else:
        return FORMULARIO_ATIVO, PONTUACAO_ATIVO

import re
import json
import logging

def extrair_json_valido(resposta, campo_id, neotel_tipo_discador, limite=3):
    """
    Extrai um JSON válido da resposta do modelo. Garante no máximo `limite` tentativas, SEM recursão.
    """
    for tentativa in range(limite):
        try:
            json_match = re.search(r'\{.*\}', resposta.content, re.DOTALL)
            if json_match:
                resultado = json.loads(json_match.group())
                if resultado.get("status") not in ["Conforme", "Erro Grave"]:
                    resultado["status"] = "Erro Grave"
            else:
                raise ValueError("JSON inválido")

            # Se chegou até aqui, extraiu com sucesso
            break

        except Exception as e:
            logging.warning(f"⚠️ Erro na tentativa {tentativa + 1} ao extrair JSON para '{campo_id}': {e}")
            resultado = {
                "status": "Erro Grave",
                "justificativa": resposta.content.strip()
            }

    # Define pontuação final
    peso = PONTUACAO_RECEPTIVO.get(campo_id, 0) if neotel_tipo_discador.upper() == "RECEPTIVO" else PONTUACAO_ATIVO.get(campo_id, 0)
    pontuacao = peso if resultado.get("status") == "Conforme" else -peso
    resultado.update({"peso": peso, "pontuacao": pontuacao})
    
    return resultado


def gerar_avaliador(
    campo_id: str,
    descricao: str,
    peso: int,
    ligacao_id: str = "",
    ligacao_observacao: str = "",
    ligacao_subtabulacao: str = "",
    tabulacao_descricao: str = "",
    tipo_usuario: str = "",
    neotel_tipo_discador: str = ""
) -> Callable[[FullState], FullState]:

    def func(state: FullState) -> FullState:
        logging.info(f"📋 Avaliando item: {campo_id}")

        if campo_id == "abertura":
            transcricao_json = state.get("transcricao_json", {})
            segments = transcricao_json.get("segments") or transcricao_json.get("Segments", [])

            tempo_primeira_fala = None
            for segment in segments:
                speaker = segment.get("speaker", "").lower()
                if "atendente" in speaker or "agent" in speaker or "operador" in speaker:
                    tempo_primeira_fala = segment.get("start") or segment.get("Start", 0)
                    break

            if tempo_primeira_fala is not None:
                tempo_primeira_fala = float(tempo_primeira_fala)
                status = "Conforme" if tempo_primeira_fala <= 4.0 else "Erro Grave"
                justificativa = (
                    f"O atendente iniciou a conversa após {tempo_primeira_fala:.2f} segundos."
                    if status == "Conforme"
                    else f"O atendente demorou {tempo_primeira_fala:.2f} segundos para iniciar, ultrapassando o limite de 4s."
                )
            else:
                status = "Erro Grave"
                justificativa = "Não foi possível identificar o início da fala do atendente na transcrição."

            peso_final = PONTUACAO_RECEPTIVO.get(campo_id, 0) if neotel_tipo_discador.upper() == "RECEPTIVO" else PONTUACAO_ATIVO.get(campo_id, 0)
            pontuacao = peso_final if status == "Conforme" else -peso_final

            resultado = {
                "status": status,
                "justificativa": justificativa,
                "peso": peso_final,
                "pontuacao": pontuacao
            }

        else:
            prompt = f"""
            Você é um auditor de qualidade de atendimento. A telefonista busca validar se o possível cliente tem um precatório que possa ser vendido para a empresa xpto. Avalie a ligação com base no seguinte item do formulário:

            **Item**: {campo_id}
            **Descrição**: {descricao}

            **Instruções**:
            - Na transcrição, as falas são marcadas como 'Atendente' ou 'Cliente'. Foque apenas nas falas do 'Atendente' para avaliar este item, a menos que a descrição indique analisar o diálogo completo.
            - Ignore falas marcadas como 'Desconhecido' se possível, ou use o contexto para inferir.

            **Transcrição da ligação:**
            {state['transcricao']}

            Responda APENAS com um JSON válido no seguinte formato:
            {{
                "status": "Conforme" ou "Erro Grave",
                "justificativa": "...",
                "peso": int,
                "pontuacao": int
            }}
            """
            try:
                resposta = llm.invoke(prompt)
                resultado = extrair_json_valido(resposta, campo_id, neotel_tipo_discador)
            except Exception as e:
                logging.error(f"❌ Erro ao avaliar '{campo_id}' para ligação {ligacao_id}: {e}")
                resultado = {
                    "status": "Erro Grave",
                    "justificativa": f"Falha ao processar o campo {campo_id}: {str(e)}",
                    "peso": peso,
                    "pontuacao": -peso
                }
        # Grava resultado e pontuação
        state["resultado"][campo_id] = resultado
        return state

    return func

def query_redshift(query: str, hook: PostgresHook) -> pd.DataFrame:
    conn = hook.get_conn()
    cursor = conn.cursor()
    cursor.execute(query)
    records = cursor.fetchall()
    colnames = [desc[0] for desc in cursor.description]
    return pd.DataFrame(records, columns=colnames)

def carregar_historico_ligacoes():
    CONNECTION_ID = "redshift_conn"

    try:
        DB_NAME = Variable.get("db")
    except Exception as e:
        logging.error(f"❌ Variável Airflow 'db' não encontrada: {e}")
        return pd.DataFrame()

    redshift_hook = PostgresHook(postgres_conn_id=CONNECTION_ID, schema=DB_NAME)

    sql_query_com_not_exists = """
    select
            st.ligacao_id,
            st.ligacao_gravacao_id,
            st.ligacao_observacao,
            st.ligacao_subtabulacao,
            st.tabulacao_descricao,
            st.dw_tipo_usuario,
            st.neotel_tipo_discador 
        from
            stg.stg_ods_historico_ligacao st
        where
            1 = 1 
            and not exists( 
                select
                    1
                from
                    ods.ods_analise_qualidade_telefonia od
                where st.ligacao_id = od.ligacao_id
            )
            
            and st.neotel_tipo_discador in('Ativo','Receptivo')
            and st.dw_tipo_usuario = 'PROSPECT' 
            and st.ligacao_gravacao_id is not null
            AND LEN(TRIM(st.ligacao_gravacao_id)) > 0
        """

    sql_query_sem_not_exists = """
    select
        st.ligacao_id,
        st.ligacao_gravacao_id,
        st.ligacao_observacao,
        st.ligacao_subtabulacao,
        st.tabulacao_descricao,
        st.dw_tipo_usuario,
        st.neotel_tipo_discador 
    from
        stg.stg_ods_historico_ligacao st
    where
        1 = 1
        and st.neotel_tipo_discador in('Ativo','Receptivo')
        and st.dw_tipo_usuario = 'PROSPECT'
        and st.ligacao_gravacao_id is not null
        AND LEN(TRIM(st.ligacao_gravacao_id)) > 0
    """

    try:
        df = query_redshift(sql_query_com_not_exists, redshift_hook)
    except Exception as e:
        logging.warning(f"⚠️ Erro ao executar query com NOT EXISTS (talvez a tabela ODS ainda não exista): {e}")
        logging.info("🔁 Tentando novamente sem o filtro NOT EXISTS...")
        try:
            df = query_redshift(sql_query_sem_not_exists, redshift_hook)
        except Exception as e2:
            logging.error(f"❌ Erro ao executar query alternativa: {e2}")
            return pd.DataFrame()

    if df.empty:
        logging.info("✅ Nenhuma ligação encontrada.")
    else:
        logging.info(f"📞 {len(df)} ligações carregadas do Redshift.")

        df["pasta"] = df.apply(
            lambda row: f"rui_barbort_audio_analysis/prospect/{'ativo' if row['neotel_tipo_discador'] == 'Ativo' else 'receptivo'}/transcripts"
            if str(row["dw_tipo_usuario"]).upper() == "PROSPECT"
            else f"rui_barbort_audio_analysis/negociador/{'ativo' if row['neotel_tipo_discador'] == 'Ativo' else 'receptivo'}/transcripts",
            axis=1,
        )

        df["nome_arquivo"] = df["ligacao_gravacao_id"].apply(
            lambda x: f"audio_transcript_{x}.txt"
        )

    return df
    

def listar_arquivos_txt_no_s3(bucket: str, prefixo: str) -> list:
    s3 = boto3.client(
        "s3",
        aws_access_key_id=connection.login,
        aws_secret_access_key=connection.password,
        region_name="sa-east-1"  # ou a região que você usa
    )
    arquivos = []
    try:
        resposta = s3.list_objects_v2(Bucket=bucket, Prefix=prefixo)
        for obj in resposta.get('Contents', []):
            if obj['Key'].endswith(".txt"):
                arquivos.append(obj['Key'])
    except Exception as e:
        print(f"Erro ao listar arquivos no S3: {e}")
    return arquivos
       
def ler_json_txt_do_s3(bucket: str, pasta: str, nome_arquivo: str) -> Union[dict, list]:
    """
    Lê um arquivo .txt do S3 cujo conteúdo é JSON válido.
    As credenciais AWS são carregadas do .env.
    """
    s3 = boto3.client(
        "s3",
        aws_access_key_id=connection.login,
        aws_secret_access_key=connection.password,
        region_name="sa-east-1"  # ou a região que você usa
    )
    
    chave = f"{pasta}/{nome_arquivo}"
    logging.info(f"📥 Lendo transcrição do S3... Bucket: {bucket} | Chave: {pasta}/{nome_arquivo}")
    try:
        response = s3.get_object(Bucket=bucket, Key=chave)
        conteudo = response['Body'].read().decode('utf-8')
        try:
            dados_json = json.loads(conteudo)
        except json.JSONDecodeError as e:
            logging.error(f"Erro ao parsear JSON em {chave}: {e}")
            raise
        return dados_json

    except ClientError as e:
        if e.response['Error']['Code'] == 'NoSuchKey':
            raise FileNotFoundError(f"🚫 Arquivo não encontrado no S3: {pasta}/{nome_arquivo}")
        else:
            raise RuntimeError(f"❌ Erro ao acessar o S3: {e}")
        
def processar_transcricao_json(transcricao_json):
    """
    Processa a transcrição JSON e retorna o texto formatado para análise, incluindo speakers para evitar confusões.
    Lida com valores nulos e campos em maiúscula/minúscula.
    """
    if isinstance(transcricao_json, str):
        # Se já é string, retorna como está
        return transcricao_json
    
    if isinstance(transcricao_json, dict):
        # Tentar diferentes variações de nomes de campos
        texto_principal = None
        
        # Verificar campo 'text' (minúscula) ou 'Text' (maiúscula)
        if "text" in transcricao_json:
            texto_principal = transcricao_json["text"]
        elif "Text" in transcricao_json:
            texto_principal = transcricao_json["Text"]
        
        # Se temos o texto principal, usar ele
        if texto_principal:
            # Verificar segmentos para adicionar detalhes
            segments = transcricao_json.get("segments") or transcricao_json.get("Segments", [])
            
            if segments and len(segments) > 0:
                segmentos = []
                for segment in segments:
                    # Lidar com valores nulos
                    tempo_inicio = segment.get("start") or segment.get("Start", 0)
                    tempo_fim = segment.get("end") or segment.get("End", 0)
                    texto_segmento = segment.get("text") or segment.get("Text", "")
                    speaker = segment.get("speaker") or segment.get("Speaker", "Desconhecido")
                    
                    if tempo_inicio is None:
                        tempo_inicio = 0
                    if tempo_fim is None:
                        tempo_fim = 0
                    if texto_segmento is None:
                        texto_segmento = ""
                    if speaker is None:
                        speaker = "Desconhecido"
                    
                    # Padronizar speakers
                    speaker_lower = speaker.lower()
                    if "atendente" in speaker_lower or "agent" in speaker_lower or "operador" in speaker_lower:
                        speaker_padronizado = "Atendente"
                    elif "cliente" in speaker_lower or "customer" in speaker_lower or "lead" in speaker_lower:
                        speaker_padronizado = "Cliente"
                    else:
                        speaker_padronizado = speaker  # Mantém original se não reconhecer
                    
                    texto_segmento = str(texto_segmento).strip()
                    if texto_segmento:
                        segmentos.append(f"[{tempo_inicio:.1f}s-{tempo_fim:.1f}s] {speaker_padronizado}: {texto_segmento}")
                
                # Retorna texto principal + segmentos detalhados
                return f"TRANSCRIÇÃO COMPLETA:\n{texto_principal}\n\nDETALHES POR SEGMENTO:\n" + "\n".join(segmentos)
            else:
                return texto_principal
        else:
            # Se não tem campo 'text', tenta extrair de 'segments'
            segments = transcricao_json.get("segments") or transcricao_json.get("Segments", [])
            
            if segments:
                textos = []
                for segment in segments:
                    texto_seg = segment.get("text") or segment.get("Text", "")
                    speaker = segment.get("speaker") or segment.get("Speaker", "Desconhecido")
                    # Mesma padronização de speaker aqui, se necessário
                    if texto_seg is not None:
                        textos.append(f"{speaker}: {str(texto_seg).strip()}")
                return " ".join(textos)
    
    # Fallback: converte para string
    return str(transcricao_json)





# 2. Adicionar nós de entrada, leitura e processamento

def ler_transcricao_node(state: FullState) -> FullState:
    pasta = state["dados_redshift"].get("pasta")
    nome_arquivo = state["dados_redshift"].get("nome_arquivo")
    transcricao_json = ler_json_txt_do_s3(bucket, pasta, nome_arquivo)
    state["transcricao_json"] = transcricao_json
    return state

def processar_transcricao_node(state: FullState) -> FullState:
    texto = processar_transcricao_json(state["transcricao_json"])
    state["transcricao"] = texto
    state["resultado"] = {}
    return state

def preparar_campos_sistemicos_node(state: FullState) -> FullState:
    state["campos_sistemicos"] = {
        "ligacao_id": state["dados_redshift"].get("ligacao_id", ""),
        "ligacao_observacao": state["dados_redshift"].get("ligacao_observacao", ""),
        "ligacao_subtabulacao": state["dados_redshift"].get("ligacao_subtabulacao", ""),
        "tabulacao_descricao": state["dados_redshift"].get("tabulacao_descricao", ""),
        "dw_tipo_usuario": state["dados_redshift"].get("dw_tipo_usuario", ""),
        "neotel_tipo_discador": state["dados_redshift"].get("neotel_tipo_discador", "")
    }
    return state       

def avaliar_registros_sistemicos_node(state: FullState) -> FullState:
    logging.info("➡️ Entrou no nó avaliar_registros_sistemicos_node")
    """
    Avalia se o agente preencheu corretamente os campos sistêmicos com base na transcrição e nos resultados anteriores.
    """
    logging.info(f"📋 Avaliando item: registros_sistemicos")
    campos_sistemicos = state.get("campos_sistemicos", {})  # deve vir do Redshift

    prompt = f"""
    Você é um auditor de qualidade.
    É importante registrarmos as tabulações, registro de máscara, e as demais informações que forem pertinentes para que nos próximos atendimentos o agente tenha insumos para proporcionar um atendimento assertivo e ágil.
    Com base na transcrição abaixo e no resultado dos itens anteriores, avalie se o agente preencheu corretamente os campos sistêmicos:

    **Objetivo**: Os registros sistêmicos devem conter tabulação e observação que representem de forma precisa e útil o conteúdo da conversa. O preenchimento do campo subtabulação não é obrigatório.
    
    **Transcrição da ligação:**
    {state['transcricao']}

    **Campos sistêmicos preenchidos:**
    - Observação: {campos_sistemicos.get("ligacao_observacao", "")}
    - Tabulação: {campos_sistemicos.get("tabulacao_descricao", "")}
    - Subtabulação: {campos_sistemicos.get("ligacao_subtabulacao", "")}

    **Resultado parcial dos critérios anteriores:**
    {json.dumps(state['resultado'], indent=2)}

    Responda apenas com um JSON válido no seguinte formato:
    {{
      "status": "Conforme" ou "Erro Grave",
      "justificativa": "Explique objetivamente por que os campos estão ou não adequados"
    }}
    """

    resposta = llm.invoke(prompt)
    try:
        match = re.search(r"\{.*\}", resposta.content, re.DOTALL)
        resultado = json.loads(match.group()) if match else {
            "status": "Erro Grave",
            "justificativa": resposta.content.strip()
        }
    except:
        resultado = {
            "status": "Erro Grave",
            "justificativa": resposta.content.strip()
        }

    resultado["peso"] = 5
    resultado["pontuacao"] = resultado["peso"] if resultado["status"] == "Conforme" else -resultado["peso"]
    state["resultado"]["registros_sistemicos"] = resultado
    logging.info("⬅️ Saiu do nó avaliar_registros_sistemicos_node")
    return state

def inferir_speakers_node(state: FullState) -> FullState:
    """
    Usa o LLM para inferir quem é o atendente e o cliente em cada segmento da transcrição.
    """
    logging.info("🔍 Inferindo speakers na transcrição...")
    transcricao_json = state.get("transcricao_json", {})
    segments = transcricao_json.get("segments") or transcricao_json.get("Segments", [])
    
    if not segments:
        logging.warning("⚠️ Nenhum segmento encontrado para inferência de speakers.")
        return state
    
    # Preparar texto para o LLM
    texto_segmentos = "\n".join(
        f"[{seg.get('start', 0):.1f}s-{seg.get('end', 0):.1f}s] {seg.get('text', '')}"
        for seg in segments
    )
    
    tipo_discador = state["dados_redshift"].get("neotel_tipo_discador", "").upper()
    prompt = f"""
    Você é um assistente que identifica quem é o atendente e o cliente em uma transcrição de ligação telefônica.
    **Contexto**: Esta é uma ligação {'ativa' if tipo_discador == 'ATIVO' else 'receptiva'}.
    - Em ligações ativas, o atendente geralmente inicia, usa saudações formais, menciona a empresa (Pejus) e faz perguntas profissionais.
    - O cliente responde de forma mais casual, pode perguntar "De onde?" ou mencionar questões pessoais.
    - Nomes próprios (ex: 'Danieli' para atendente, 'Adalto' para cliente) são pistas importantes.

    **Transcrição**:
    {texto_segmentos}

    Para cada segmento, atribua um speaker: 'Atendente' ou 'Cliente'. Se não for claro, use 'Desconhecido'.
    Responda com um JSON no formato:
    [
        {{"id": 0, "speaker": "Atendente"}},
        {{"id": 1, "speaker": "Cliente"}},
        ...
    ]
    """
    
    try:
        resposta = llm.invoke(prompt)
        match = re.search(r'\[.*\]', resposta.content, re.DOTALL)
        if match:
            speakers = json.loads(match.group())
        else:
            logging.error("❌ Falha ao extrair JSON de speakers.")
            speakers = [{"id": seg["id"], "speaker": "Desconhecido"} for seg in segments]
        
        # Atualizar transcrição_json com speakers
        for seg in segments:
            for speaker_info in speakers:
                if speaker_info["id"] == seg["id"]:
                    seg["speaker"] = speaker_info["speaker"]
                    break
        
        state["transcricao_json"] = transcricao_json
        logging.info("✅ Speakers inferidos com sucesso.")
    except Exception as e:
        logging.error(f"❌ Erro ao inferir speakers: {e}")
        # Fallback: todos como Desconhecido
        for seg in segments:
            seg["speaker"] = "Desconhecido"
        state["transcricao_json"] = transcricao_json
    
    return state

def avaliar_contexto_ligacao_node(state: FullState) -> FullState:
    """
    Avalia se o agente preencheu corretamente os campos sistêmicos com base na transcrição e nos resultados anteriores.
    """
    logging.info(f"📋 Avaliando item: contexto_ligacao")

    prompt = f"""
    Você é um auditor de qualidade de atendimento. A telefonista busca iniciar uma conversa com o cliente.
    Verifique simplemente se a ligação foi atendida, se a telefonista conseguiu conversar com o clinete, se o cliente não quis conversar, ou se a ligação caiu sem nenhuma conversa.

    **Objetivo**: Entender o contexto da conversa antes de iniciar a validação.

    **Transcrição da ligação:**
    {state['transcricao']}

    Responda apenas com um JSON válido no seguinte formato:
    {{
      "status": "Conforme" ou "Erro Grave",
      "justificativa": "Explique objetivamente o ocorrido, se houve o diálogo."
    }}
    """

    resposta = llm.invoke(prompt)
    try:
        match = re.search(r"\{.*\}", resposta.content, re.DOTALL)
        resultado = json.loads(match.group()) if match else {
            "status": "Erro Grave",
            "justificativa": resposta.content.strip()
        }
    except:
        resultado = {
            "status": "Erro Grave",
            "justificativa": resposta.content.strip()
        }
    logging.info(f"📋 Resultado do contexto da ligação: {resultado}")
    resultado["peso"] = 0
    resultado["pontuacao"] = 0
    state["resultado"]["contexto_ligacao"] = resultado
    return state    

def gravar_resultados_node(state: FullState) -> FullState:
    logging.info("📥 Iniciando gravação de resultados...")
    resultado_dict = state.get("resultado", {})
    if not isinstance(resultado_dict, dict):
        logging.warning("⚠️ 'resultado' não é um dicionário. Nada será gravado.")
        return state
    try:
        ligacao_id = state.get("dados_redshift", {}).get("ligacao_id", "")
        redshift_hook = PostgresHook(postgres_conn_id="redshift_conn", schema=DB_NAME)

        create_sql = """
        CREATE TABLE IF NOT EXISTS ods.ods_analise_qualidade_telefonia (
            ligacao_id VARCHAR(100),
            item VARCHAR(100),
            status VARCHAR(50),
            justificativa VARCHAR(2000),
            pontuacao INT,
            conversa_valida INT DEFAULT 1,
            data_hora_execucao TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
        redshift_hook.run(create_sql)

        conversa_valida = 1
        if state["resultado"].get("contexto_ligacao", {}).get("status") == "Erro Grave":
            conversa_valida = 0

        rows = []
        for item, resultado in state.get("resultado", {}).items():
            rows.append((
                ligacao_id,
                item,
                resultado.get("status", ""),
                resultado.get("justificativa", ""),
                resultado.get("pontuacao", 0),
                conversa_valida,
                datetime.utcnow()
            ))

        if rows:
            redshift_hook.insert_rows(
                table="ods.ods_analise_qualidade_telefonia",
                rows=rows,
                target_fields=["ligacao_id", "item", "status", "justificativa", "pontuacao", "conversa_valida", "data_hora_execucao"]
            )
            logging.info(f"✅ Resultados gravados no Redshift para ligação {ligacao_id}")
        else:
            logging.warning(f"⚠️ Nenhum resultado encontrado para gravar para ligação {ligacao_id}")

    except Exception as e:
        logging.error(f"❌ Erro ao gravar resultados no Redshift para ligação {ligacao_id}: {e}")
    
    return state


def criar_full_graph(formulario_items, pontuacoes):
    full_graph = StateGraph(FullState)

    # Nós fixos
    full_graph.add_node("ler_transcricao", ler_transcricao_node)
    full_graph.add_node("inferir_speakers", inferir_speakers_node)
    full_graph.add_node("processar_transcricao", processar_transcricao_node)
    full_graph.add_node("preparar_campos_sistemicos", preparar_campos_sistemicos_node)
    full_graph.add_node("avaliar_registros_sistemicos", avaliar_registros_sistemicos_node)
    full_graph.add_node("avaliar_contexto_ligacao", avaliar_contexto_ligacao_node)
    full_graph.add_node("gravar_resultados", gravar_resultados_node)

    avaliadores = []

    def gerar_func_avaliador_dinamico(campo_id, descricao, peso):
        def func(state: FullState) -> FullState:
            state["item_atual"] = campo_id  # garante controle no estado
            return gerar_avaliador(
                campo_id,
                descricao,
                peso=peso,
                ligacao_id=state["dados_redshift"].get("ligacao_id", ""),
                ligacao_observacao=state["dados_redshift"].get("ligacao_observacao", ""),
                ligacao_subtabulacao=state["dados_redshift"].get("ligacao_subtabulacao", ""),
                tabulacao_descricao=state["dados_redshift"].get("tabulacao_descricao", ""),
                tipo_usuario=state["dados_redshift"].get("dw_tipo_usuario", ""),
                neotel_tipo_discador=state["dados_redshift"].get("neotel_tipo_discador", "")
            )(state)
        return func

    # Adiciona avaliadores
    for campo_id, descricao in formulario_items:
        peso = pontuacoes.get(campo_id, 0)
        node_name = f"avaliar_{campo_id}"
        full_graph.add_node(node_name, gerar_func_avaliador_dinamico(campo_id, descricao, peso))
        avaliadores.append(node_name)

    if not avaliadores:
        raise ValueError("Nenhum avaliador foi adicionado ao grafo. Verifique `formulario_items`.")
    
    
    # 1. Conexões fixas até o nó condicional
    full_graph.set_entry_point("ler_transcricao")
    full_graph.add_edge("ler_transcricao", "inferir_speakers")
    full_graph.add_edge("inferir_speakers", "processar_transcricao")
    full_graph.add_edge("processar_transcricao", "preparar_campos_sistemicos")
    full_graph.add_edge("preparar_campos_sistemicos", "avaliar_contexto_ligacao")
    


    # 2. Condicional que define próximo passo
    

    full_graph.add_conditional_edges(
        "avaliar_contexto_ligacao",
        lambda state: avaliadores[0] if state["resultado"].get("contexto_ligacao", {}).get("status") == "Conforme" else "gravar_resultados"
    )
    
    # 3. Caminho se "Conforme": conectar todos os avaliadores
    for i in range(len(avaliadores) - 1):
        full_graph.add_edge(avaliadores[i], avaliadores[i + 1])

    
    # 4. Último avaliador leva a registros_sistemicos
    ultimo_avaliador = avaliadores[-1]
    full_graph.add_edge(ultimo_avaliador, "avaliar_registros_sistemicos")

    # 5. Conexão final: sempre vai para gravar_resultados
    full_graph.add_edge("avaliar_registros_sistemicos", "gravar_resultados")
    #full_graph.set_finish_point("gravar_resultados")
    full_graph.add_edge("gravar_resultados", END)

    return full_graph.compile()




def run(lote_ligacoes=None):
    logging.info("🚀 Iniciando execução do LangGraph para lote...")
    
    # Se lote_ligacoes for fornecido, converte para DataFrame; senão, carrega do Redshift
    if lote_ligacoes is not None:
        df_ligacoes = pd.DataFrame(lote_ligacoes)
    else:
        df_ligacoes = carregar_historico_ligacoes()
    
    if df_ligacoes.empty:
        logging.warning("⚠️ Nenhuma ligação encontrada para avaliação.")
        return

    for _, linha in df_ligacoes.iterrows():
        dados = linha.to_dict()
        tipo_discador = dados.get("neotel_tipo_discador", "").upper()

        formulario_items, pontuacoes = obter_formulario_e_pontuacao(tipo_discador)

        logging.info(f"🧾 Tipo de discador: {tipo_discador} | Itens do formulário: {len(formulario_items)}")

        full_app = criar_full_graph(formulario_items, pontuacoes)

        arquivo = f"audio_transcript_{dados['ligacao_gravacao_id']}.txt"
        dados["nome_arquivo"] = arquivo

        logging.info(f"📞 Avaliando ligação: {dados.get('ligacao_id')} | Arquivo: {arquivo}")

        dir_tipo_discador = "ativo" if tipo_discador == "ATIVO" else "receptivo"
        pasta = f"rui_barbort_audio_analysis/prospect/{dir_tipo_discador}/transcripts"

        try:
            logging.info("📥 Lendo transcrição do S3...")
            transcricao_json = ler_json_txt_do_s3(bucket, pasta, arquivo)

            logging.info("🧾 Processando transcrição...")
            transcricao_processada = processar_transcricao_json(transcricao_json)

            logging.info("🤖 Executando avaliação com LangGraph...")
            entrada = {
                "transcricao": transcricao_processada,
                "transcricao_json": transcricao_json,  
                "resultado": {},                 
                "dados_redshift": dados,
                "tentativas_registros": 0
            }

            resultado = full_app.invoke(entrada, config={"recursion_limit": 50})
            logging.info("✅ Avaliação finalizada com sucesso")

        except FileNotFoundError as e:
            logging.warning(f"⚠️ Ligação pulada – {str(e)}")
            continue
        except Exception as e:
            logging.error(f"❌ Erro ao avaliar ligação {dados.get('ligacao_id')}: {e}")
            continue

    logging.info("🏁 Lote processado com sucesso.")