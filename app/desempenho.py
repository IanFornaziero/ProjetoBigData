from pathlib import Path
import json
import pandas as pd
import plotly.express as px
import streamlit as st
from app.execucoes import opcoes_execucoes


def renderizar(root):
    st.header('Desempenho observado')
    st.caption('Execuções reais, incluindo falhas e timeout. Tempos de carga incluem índices/validação; não são benchmark puro de consultas.')
    b=pd.read_csv(root/'benchmarks/resultados.csv')
    b=b[~b.experimento.astype(str).str.contains('smoke|teste|conexoes',case=False,regex=True)].copy()
    st.subheader('1 · Duração das execuções, incluindo falhas')
    trabalhos=b[~b.experimento.astype(str).isin(['painel_anual','painel_qualidade'])].sort_values('execucao',kind='stable').copy()
    trabalhos['numero_execucao']=range(1,len(trabalhos)+1)
    opcoes=opcoes_execucoes(root)
    nomes={v['arquivo'].parent.name:k for k,v in opcoes.items()}
    trabalhos['processo']=trabalhos.execucao.map(nomes).fillna(trabalhos.experimento)
    fig=px.bar(trabalhos,x='numero_execucao',y='tempo_s',color='status',hover_data=['processo','execucao','tecnologia'],
        labels={'numero_execucao':'Execução','tempo_s':'Duração (s)','execucao':'Data/ID original'})
    fig.update_xaxes(tickmode='linear',dtick=1)
    st.plotly_chart(fig,width='stretch')
    if opcoes:
        nome=st.selectbox('Execução para CPU/RAM',list(opcoes),index=len(opcoes)-1)
        selecionada=opcoes[nome]
        estados={'concluido':'concluído','executando':'em execução','iniciado':'iniciado',
                 'falha':'falha','timeout':'tempo limite excedido','encerrado':'encerrado',
                 'interrompido':'interrompido','encerrado_pelo_usuario':'encerrado pelo usuário'}
        indicador=' Status na captura histórica: ' if selecionada.get('historico') else ' Status: '
        st.caption(selecionada['nota']+indicador+estados.get(selecionada['status'],selecionada['status'])+'.')
        rows=[]
        for l in selecionada['arquivo'].read_text(encoding='utf-8').splitlines():
            try:
                r=json.loads(l)
                if 'tempo_s' in r and 'ram_bytes' in r: rows.append(r)
            except json.JSONDecodeError: pass
        d=pd.DataFrame(rows)
        if not d.empty:
            st.subheader('2 · CPU ao longo da execução')
            st.plotly_chart(px.line(d,x='tempo_s',y='cpu_pct',labels={'tempo_s':'Tempo (s)','cpu_pct':'CPU (% de um núcleo)'}),width='stretch')
            d['ram_gib']=d.ram_bytes/1024**3
            st.subheader('3 · RAM ao longo da execução')
            st.plotly_chart(px.line(d,x='tempo_s',y='ram_gib',labels={'tempo_s':'Tempo (s)','ram_gib':'RAM amostrada (GiB)'}),width='stretch')
            st.caption('Exportação/Silver/Gold: soma dos contêineres. Publicação: RSS/CPU do cliente. Não mede servidores remotos.')
    p=root/'reports/parte2/servico/20261203T135337662088Z/resumo.json'
    if not p.exists(): p=root/'benchmarks/evidencias/servico/20261203T135337662088Z/resumo.json'
    if p.exists():
        r=json.loads(p.read_text(encoding='utf-8'))
        st.subheader('4 · Armazenamento do recorte por representação')
        pasta=root/'data/servico/20261203T134706243100Z'
        tamanho=sum(f.stat().st_size for f in pasta.rglob('*.parquet') if 'documentos' not in f.relative_to(pasta).parts) if pasta.exists() else None
        medida=root/'benchmarks/evidencias/armazenamento.json'
        if tamanho is None and medida.exists(): tamanho=json.loads(medida.read_text(encoding='utf-8'))['parquet_dimensional_bytes']
        valores=[('Parquet dimensional',tamanho),('PostgreSQL + índices',float(r['postgres']['dw_bytes'])),('Mongo storage + índices',r['mongo']['storage_bytes']+r['mongo']['index_bytes'])]
        d=pd.DataFrame([(n,v/1e6) for n,v in valores if v is not None],columns=['Representação','MB'])
        st.plotly_chart(px.bar(d,x='Representação',y='MB',color='Representação'),width='stretch')
        st.caption('Mesmos fatos e dimensões, com organização física diferente. Mongo também mantém documentos embutidos; Parquet exclui a cópia documental auxiliar.')
        st.subheader('5 · Latência observada de consultas equivalentes')
        rows=[]
        for banco in ('postgres','mongo'):
            for q,v in r[banco]['consultas'].items():
                if 'segundos' in v: rows.append({'Consulta':q,'Banco':banco,'Tempo (s)':v['segundos']})
        st.plotly_chart(px.bar(pd.DataFrame(rows),x='Consulta',y='Tempo (s)',color='Banco',barmode='group'),width='stretch')
        st.caption('Uma execução por consulta. Não representa mediana, desvio-padrão ou superioridade geral de um banco.')
    medidos=sorted((root/'reports/parte2/benchmark_painel').glob('*/resumo.json'))
    if not medidos: medidos=sorted((root/'benchmarks/evidencias/benchmark_painel').glob('*/resumo.json'))
    if medidos:
        r=json.loads(medidos[-1].read_text(encoding='utf-8')); d=pd.DataFrame(r.get('grupos',[]))
        if not d.empty:
            st.subheader('6 · Consultas sem cache: tempo por tamanho do recorte')
            st.plotly_chart(px.line(d,x='linhas',y='mediana_s',color='tecnologia',line_dash='consulta',markers=True,
                error_y='desvio_padrao_s',log_x=True,labels={'linhas':'Observações no recorte (escala log)','mediana_s':'Mediana (s)'}),width='stretch')
            st.caption('Cinco repetições válidas por caso na amostra original da etapa 4 (70.488 fatos), antes da ampliação histórica. Aquecimento separado e ordem alternada. Barras: desvio-padrão. Rede e cache do servidor influenciam o tempo.')
    st.info('Speedup por número de executores e consultas Silver × Gold exigem experimentos adicionais. Não há dados controlados suficientes para essas comparações.')
    st.dataframe(b.drop(columns=['relatorio'],errors='ignore'),hide_index=True)
