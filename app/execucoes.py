"""Nomes de apresentação das execuções; os caminhos e relatórios são preservados."""
import json


PROCESSOS={
    'silver':('limpeza_dados_spark','Aplica as regras de limpeza e grava a camada Silver com Spark.'),
    'gold':('criacao_gold_spark','Constrói dimensões, tabela fato, agregações e consultas da Gold.'),
    'exportacao_servico':('preparacao_carga_bancos','Prepara o recorte comum para carregar nos bancos.'),
    'servico':('carga_bancos','Carrega e valida os dados no Supabase e no MongoDB.'),
    'historico_painel':('preparacao_historico_spark','Calcula os resumos da Gold completa para os gráficos de 2004–2025.'),
    'publicacao_historico':('carga_historico_bancos','Publica os resumos históricos nos dois bancos para o painel.'),
    'painel':('funcionamento_painel','Acompanha o processo local do painel Streamlit durante seu funcionamento.'),
    'benchmark_painel':('teste_consultas_bancos','Mede consultas de leitura nos dois bancos.'),
    'leitor_mongo':('verificacao_leitura_mongo','Verifica o acesso de leitura usado pelo painel no MongoDB.'),
}


def opcoes_execucoes(root):
    contadores={}; resultado={}
    fontes={}
    for base in (root/'benchmarks/evidencias',root/'reports/parte2'):
        for p in base.glob('*/*/amostras.jsonl'): fontes[(p.parent.parent.name,p.parent.name)]=p
    arquivos=sorted(fontes.values(),key=lambda p:(p.parent.name,p.parent.parent.name))
    for p in arquivos:
        meta={}
        for nome in ('resumo.json','desempenho.json'):
            try: meta.update(json.loads((p.parent/nome).read_text(encoding='utf-8')))
            except (OSError,ValueError): pass
        etapa=p.parent.parent.name
        processo,nota=PROCESSOS.get(etapa,(etapa,'Acompanha os recursos utilizados por este processo.'))
        if etapa=='servico' and (meta.get('acao')=='verificar_conexoes' or
            (meta.get('fase')=='conexoes' and meta.get('status')=='concluido' and not meta.get('postgres'))):
            processo,nota='verificacao_conexoes','Testa a conexão com os bancos; não carrega dados.'
        contadores[processo]=contadores.get(processo,0)+1
        rotulo=f'{processo} {contadores[processo]}'
        resultado[rotulo]={'arquivo':p,'nota':nota,'status':meta.get('status','não informado'),
                         'historico':bool(meta.get('copia_historica'))}
    return resultado
