"""Painel público ANP: somente consultas de leitura, sem exibir configurações."""
from pathlib import Path
import sys,json,time,threading
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from app.dados import consulta_pg,consulta_mongo
from app.analises import nacional,etanol,variacoes
from app.mapas import mapa
ROOT=Path(__file__).resolve().parents[1]
UF_COD=dict(zip('RO AC AM RR PA AP TO MA PI CE RN PB PE AL SE BA MG ES RJ SP PR SC RS MS MT GO DF'.split(),[str(x) for x in (11,12,13,14,15,16,17,21,22,23,24,25,26,27,28,29,31,32,33,35,41,42,43,50,51,52,53)]))
st.set_page_config(page_title='Combustíveis • ANP',page_icon='⛽',layout='wide')
st.title('⛽ Preços de combustíveis no Brasil')
try:
    HISTORICO=bool(st.secrets.get('HISTORICO_COMPLETO',False))
    CONFIGURADO=bool(st.secrets.get('SUPABASE_READONLY_DB_URL')) and bool(st.secrets.get('MONGODB_READONLY_URI'))
except (FileNotFoundError,KeyError): HISTORICO=False; CONFIGURADO=False
st.caption('ANP • Gold completa 2004–2025 • preços nominais' if HISTORICO else 'ANP • recorte de serviço 2018–2025 • preços nominais')


@st.cache_resource
def conexao(fonte):
    if fonte=='Supabase':
        import psycopg
        c=psycopg.connect(st.secrets['SUPABASE_READONLY_DB_URL'],connect_timeout=15,autocommit=True)
        c.execute('SET default_transaction_read_only=on'); c.execute('SET statement_timeout=20000')
        return c,threading.RLock()
    from pymongo import MongoClient
    c=MongoClient(st.secrets['MONGODB_READONLY_URI'],serverSelectionTimeoutMS=15000)
    return c[st.secrets['MONGODB_DATABASE']],None


@st.cache_data(ttl=300,max_entries=200)
def dados(fonte,tipo,f):
    import psutil
    from datetime import datetime,timezone
    t=time.perf_counter(); proc=psutil.Process(); cpu=proc.cpu_times(); ram=proc.memory_info().rss
    evento=dict(fonte=fonte,consulta=tipo,filtros=f,status='iniciado',inicio_utc=datetime.now(timezone.utc).isoformat())
    try:
        c,lock=conexao(fonte)
        if lock:
            with lock: r=consulta_pg(c,tipo,f)
        else: r=consulta_mongo(c,tipo,f)
        evento.update(status='concluido',linhas=len(r))
        return pd.DataFrame(r),time.perf_counter()-t
    except Exception as e:
        evento.update(status='falha',classe_erro=type(e).__name__); raise
    finally:
        elapsed=time.perf_counter()-t; depois=proc.cpu_times()
        evento.update(segundos=elapsed,cpu_media_pct=100*(depois.user+depois.system-cpu.user-cpu.system)/max(elapsed,1e-9),
            ram_max_bytes_amostrado=max(ram,proc.memory_info().rss),metodo='CPU/RSS processo local em cache miss, amostras início/fim; sessões concorrentes podem interferir')
        destino=ROOT/'reports/parte2/consultas_painel'; destino.mkdir(parents=True,exist_ok=True)
        with (destino/(datetime.now(timezone.utc).date().isoformat()+'.jsonl')).open('a',encoding='utf-8') as log:
            log.write(json.dumps(evento,ensure_ascii=False)+'\n')


@st.cache_data(ttl=900)
def opcoes(fonte,historico=False):
    c,lock=conexao(fonte)
    if lock:
        with lock:
            rows=c.execute('SELECT DISTINCT produto,unidade_de_medida,estado_sigla FROM dw.painel_anual' if historico else 'SELECT DISTINCT produto,unidade_de_medida,estado_sigla FROM dw.vw_precos').fetchall()
    else:
        col=c.painel_anual if historico else c.fatos
        campos={'p':'$produto','u':'$unidade_de_medida','uf':'$estado_sigla'} if historico else {'p':'$combustivel.produto','u':'$combustivel.unidade','uf':'$local.uf'}
        rows=[(r['_id']['p'],r['_id']['u'],r['_id']['uf']) for r in col.aggregate([{'$group':{'_id':campos}}],maxTimeMS=20000)]
    return [sorted({r[i] for r in rows if r[i] is not None}) for i in range(3)]


fonte=st.sidebar.selectbox('Fonte de dados',['Supabase','MongoDB Atlas'])
pagina=st.sidebar.radio('Navegar',['Visão geral','Análises','Desempenho'],index=0 if CONFIGURADO else 2)
if pagina=='Desempenho':
    if not CONFIGURADO: st.info('Modo de avaliação: métricas históricas disponíveis sem credenciais. Configure as conexões de leitura para consultar as análises nos bancos.')
    from app.desempenho import renderizar
    renderizar(ROOT)
    st.stop()
if st.sidebar.button('Atualizar consultas'):
    dados.clear(); opcoes.clear()
try:
    produtos,unidades,ufs=opcoes(fonte,HISTORICO)
except Exception as exc:
    st.error('Conexão de leitura indisponível. Confira as credenciais e o acesso por IP. Código: '+type(exc).__name__)
    st.stop()
inicio,fim=st.sidebar.slider('Período (anos)',2004 if HISTORICO else 2018,2025,(2004,2025) if HISTORICO else (2018,2025))
selufs=st.sidebar.multiselect('Estados',ufs,default=ufs)
selprod=st.sidebar.multiselect('Combustíveis',produtos,default=[p for p in ('GASOLINA','ETANOL') if p in produtos])
unidade=st.sidebar.selectbox('Unidade',unidades,index=unidades.index('R$ / litro') if 'R$ / litro' in unidades else 0)
if not selufs or not selprod:
    st.info('Selecione pelo menos um estado e um combustível.'); st.stop()
foco=st.sidebar.selectbox('Estado de destaque',selufs,index=selufs.index('SP') if 'SP' in selufs else 0)
ano=st.sidebar.selectbox('Ano de destaque',list(range(inicio,fim+1)),index=fim-inicio)
minimo=st.sidebar.number_input('Mínimo de observações por grupo',min_value=1,max_value=1000,value=1,step=1)
f=dict(inicio=inicio,fim=fim,ufs=tuple(selufs),produtos=tuple(selprod),unidade=unidade,foco=foco,ano=ano,minimo=int(minimo),historico=HISTORICO)
st.sidebar.caption('Grupos pequenos são exibidos com sua contagem. Amostras pequenas exigem cautela na interpretação.')
st.sidebar.caption('Resumos calculados sobre toda a Gold. 2014 contém apenas o segundo semestre.' if HISTORICO else 'Banco de serviço amostrado; resultados podem diferir da base completa.')


def carregar(tipo):
    t=time.perf_counter()
    try: df,tempo=dados(fonte,tipo,f)
    except Exception as e:
        st.warning('Consulta indisponível ('+type(e).__name__+'). Tente atualizar ou trocar a fonte.')
        return pd.DataFrame()
    st.caption(f'{fonte} • {tipo} • consulta original {tempo:.3f} s • atendimento/cache {time.perf_counter()-t:.3f} s • cache até 5 min')
    return df


def grafico(titulo,df,construir):
    st.subheader(titulo)
    if df.empty:
        st.info('Nenhum resultado com os filtros selecionados. Isso não implica ausência de pesquisa no estado em outros anos ou produtos.'); return
    fig=construir(df)
    fig.update_layout(template='plotly_white',legend_title_text='Combustível',margin=dict(t=25,b=35,l=20,r=20))
    if titulo.startswith('5 ·'): fig.update_layout(height=max(450,min(1600,30*len(df)+120)))
    st.plotly_chart(fig,width='stretch')
    st.caption('Fonte: ANP / Gold de serviço • filtros e mínimo de observações aplicados no banco.')


qual=carregar('qualidade') if pagina!='Desempenho' else pd.DataFrame()
if pagina=='Visão geral':
    if not qual.empty:
        a,b,c=st.columns(3); total=int(qual.total.sum()); apt=int(qual.aptos.sum())
        a.metric('Registros no recorte',f'{total:,}'.replace(',','.'))
        b.metric('Aptos para análise',f'{apt:,}'.replace(',','.'))
        c.metric('Aproveitamento',f'{100*apt/total:.1f}%')
    anual=carregar('anual')
    comparacao=st.radio('Referência da variação de preço',['Ano anterior','Ano inicial'],horizontal=True)
    coluna='variacao_pct' if comparacao=='Ano anterior' else 'aumento_pct'
    grafico('1 · Variação da média das UFs selecionadas',nacional(anual,inicio,fim),lambda d:px.line(d,x='ano',y=coluna,color='produto',markers=True,hover_data=['ufs','preco_medio'],labels={coluna:f'Variação em relação ao {comparacao.lower()} (%)','ano':'Ano'}))
    st.caption('Média simples das médias estaduais em painel fixo. Só entram UFs com dados em todos os anos selecionados; não é média ponderada por vendas.')
    grafico('2 · Quanto o etanol é mais barato que a gasolina?',etanol(anual,inicio,fim),lambda d:px.bar(d,x='ano',y='diferenca_pct',labels={'diferenca_pct':'Diferença em relação à gasolina (%)','ano':'Ano'}))
    st.caption('Selecione GASOLINA e ETANOL na unidade de litro. A diferença de preço não mede rendimento do veículo.')
elif pagina=='Análises':
    anual=carregar('anual')
    if not anual.empty:
        fuel=st.selectbox('Combustível dos mapas',sorted(anual.produto.unique()))
        geo=json.loads((ROOT/'app/assets/ufs.geojson').read_text(encoding='utf-8'))
        m=anual[(anual.ano==ano)&(anual.produto==fuel)]
        grafico(f'3 · Preço médio de {fuel} em {ano}',m,lambda d:mapa(d,geo,'preco_medio',unidade))
        st.caption('Cinza: UF sem valor exibido com estes filtros. Isso não significa preço zero ou ausência de pesquisa em todo o histórico.')
        v=variacoes(anual,['produto','unidade_de_medida','estado_sigla'],'ano')
        m=v[(v.ano==ano)&(v.produto==fuel)].dropna(subset=['variacao_pct'])
        grafico(f'4 · Variação anual de {fuel} em {ano}',m,lambda d:mapa(d,geo,'variacao_pct','Variação anual (%)'))
    marcas=carregar('bandeira')
    for produto in ('GASOLINA','ETANOL'):
        d=marcas[marcas.produto==produto].sort_values('preco_medio') if not marcas.empty else marcas
        grafico(f'5 · {produto}: preço por bandeira — {foco}/{ano}',d,lambda d:px.bar(d,x='preco_medio',y='bandeira',orientation='h',hover_data=['observacoes'],labels={'preco_medio':unidade,'bandeira':'Bandeira'}))
    compra=carregar('compra')
    grafico(f'6 · Acréscimo sobre compra por bandeira — {foco}',compra,lambda d:px.bar(d,x='acrescimo_pct',y='bandeira',color='produto',barmode='group',orientation='h',labels={'acrescimo_pct':'Acréscimo sobre compra (%)'}))
    st.caption('Somente pares válidos entre 2018 e agosto de 2020, dentro do período selecionado. Não representa lucro do posto.')
    if not qual.empty:
        q=qual.sort_values('ano').copy(); q['crescimento_pct']=(100*(q.total/q.total.shift(1)-1)).where(q.ano==q.ano.shift(1)+1)
        grafico('7 · Crescimento do número de registros',q.dropna(subset=['crescimento_pct']),lambda d:px.bar(d,x='ano',y='crescimento_pct',labels={'crescimento_pct':'Variação de registros (%)'}))
        st.caption('Volume de observações da pesquisa no recorte, não crescimento do mercado.')
    caixa=carregar('box')
    if not caixa.empty:
        if 'precos' in caixa:
            caixa=caixa.explode('precos'); caixa['precos']=caixa.precos.astype(float)
    def box(d):
        if 'q1' in d:
            return go.Figure(go.Box(x=d.estado_sigla,q1=d.q1,median=d.mediana,q3=d.q3,lowerfence=d.limite_inferior,upperfence=d.limite_superior,boxpoints=False))
        return px.box(d,x='estado_sigla',y='precos',points=False,labels={'precos':unidade,'estado_sigla':'Estado'})
    grafico(f'8 · Dispersão da gasolina por UF — {ano}',caixa,box)
    mensal=carregar('mensal')
    if not mensal.empty:
        mensal=variacoes(mensal,['produto','unidade_de_medida','estado_sigla'],'competencia')
    grafico(f'9 · Evolução mensal — {foco}',mensal,lambda d:px.line(d,x='competencia',y='preco_medio',color='produto',markers=True,hover_data=['observacoes','variacao_pct'],labels={'preco_medio':unidade,'competencia':'Mês'}))
    if not mensal.empty:
        st.caption('Maiores altas e quedas por ano/combustível; meses ausentes não geram variação artificial.')
        d=mensal.dropna(subset=['variacao_pct']).copy(); d['ano']=pd.to_datetime(d.competencia).dt.year
        if not d.empty:
            ids=set(d.groupby(['ano','produto']).variacao_pct.idxmax())|set(d.groupby(['ano','produto']).variacao_pct.idxmin())
            st.dataframe(d.loc[sorted(ids),['competencia','produto','variacao_pct']],hide_index=True)
    if not qual.empty:
        q=qual.melt(id_vars='ano',value_vars=['total','validos','aptos'],var_name='Situação',value_name='Registros')
        grafico('10 · Qualidade: entrada, válidos e aptos',q,lambda d:px.bar(d,x='ano',y='Registros',color='Situação',barmode='group'))
    if not anual.empty:
        cobertura=anual.groupby(['ano','produto'],as_index=False).estado_sigla.nunique().rename(columns={'estado_sigla':'ufs'})
        grafico('11 · Cobertura das UFs com dados',cobertura,lambda d:px.bar(d,x='ano',y='ufs',color='produto',barmode='group',labels={'ufs':f'UFs com pelo menos {minimo} observação(ões)'}))
else:
    from app.desempenho import renderizar
    renderizar(ROOT)
