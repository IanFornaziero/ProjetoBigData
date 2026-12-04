"""Tabelas gold, colunas derivadas e visualizações da silver ANP."""
from __future__ import annotations

import argparse
import json
import math
import tempfile
import os
import shutil
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd
import numpy as np
import plotly.express as px
import plotly.graph_objects as go

UF_COD = dict(zip('RO AC AM RR PA AP TO MA PI CE RN PB PE AL SE BA MG ES RJ SP PR SC RS MS MT GO DF'.split(),
                 '11 12 13 14 15 16 17 21 22 23 24 25 26 27 28 29 31 32 33 35 41 42 43 50 51 52 53'.split()))


def lit(s):
    return "'"+str(s).replace("'","''")+"'"


def _valores_json(valor):
    """Converte ausências para JSON null, sem alterar tabelas ou preencher lacunas."""
    if valor is pd.NA or valor is pd.NaT:
        return None
    if isinstance(valor,dict):
        return {k:_valores_json(v) for k,v in valor.items()}
    if isinstance(valor,(list,tuple)):
        return [_valores_json(v) for v in valor]
    if isinstance(valor,np.ndarray):
        return _valores_json(valor[()]) if valor.ndim==0 else [_valores_json(v) for v in valor]
    if isinstance(valor,np.datetime64):
        return None if np.isnat(valor) else str(valor)
    if isinstance(valor,np.generic):
        return _valores_json(valor.item())
    if isinstance(valor,float) and not math.isfinite(valor):
        return None
    if isinstance(valor,pd.Timestamp):
        return valor.isoformat()
    return valor


def preparar_figura_json(fig):
    return go.Figure(_valores_json(fig.to_plotly_json()))


def _executar_local(raiz='/content/drive/MyDrive/Projeto_BigData', snapshot=None,
                          geojson=None, ano_inicio=2018, ano_fim=2025, ano_destaque=2025,
                          uf='SP', memoria='1GB', min_observacoes=30, progresso=print):
    if not ano_inicio <= ano_destaque <= ano_fim or min_observacoes < 1:
        raise ValueError('Confira o período, o ano de destaque e o mínimo de observações.')
    uf=uf.upper()
    if uf not in UF_COD:
        raise ValueError('UF inválida.')
    raiz=Path(raiz).resolve()
    if snapshot is None:
        meta=json.loads((raiz/'data/silver/anp/ultima_execucao.json').read_text(encoding='utf-8'))
        if meta.get('status')!='concluido':
            raise ValueError('Selecione uma silver concluída.')
        snapshot=Path(meta['saida'])
        if not snapshot.is_dir():
            snapshot=raiz/'data/silver/anp'/snapshot.name
    snapshot=Path(snapshot).resolve()
    if not snapshot.is_dir() or not list(snapshot.rglob('*.parquet')):
        raise FileNotFoundError('Snapshot silver sem Parquets: '+str(snapshot))
    if geojson is None:
        raise ValueError('Informe a malha estadual GeoJSON; o notebook já a inclui.')
    geometria=json.loads(Path(geojson).read_text(encoding='utf-8'))
    if {str(f['properties']['codarea']) for f in geometria['features']} != set(UF_COD.values()):
        raise ValueError('GeoJSON deve conter exatamente as 27 UFs, com properties.codarea.')
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    gold=raiz/'data/gold/anp'/stamp
    saida=raiz/'reports/visualizacoes'/stamp
    gold.mkdir(parents=True); saida.mkdir(parents=True)
    tabelas={}; graficos={}; status={}
    with tempfile.TemporaryDirectory(prefix='anp_graficos_') as tmp:
        with duckdb.connect(str(Path(tmp)/'graficos.duckdb')) as con:
            con.execute('SET memory_limit='+lit(memoria))
            con.execute('SET threads=1')
            con.execute('SET preserve_insertion_order=false')
            con.execute('SET temp_directory='+lit(str(Path(tmp)/'spill')))
            con.execute(f"CREATE VIEW silver AS SELECT * FROM read_parquet({lit(snapshot.as_posix()+'/**/*.parquet')},hive_partitioning=true,union_by_name=true)")
            progresso('Materializando uma única vez as colunas necessárias no banco local')
            colunas=['data_coleta','ano','ano_origem','estado_sigla','uf_particao','produto',
                     'unidade_de_medida','cnpj_revenda','bandeira','valor_de_venda','valor_de_compra',
                     'registro_invalido','duplicado_excedente','preco_compra_invalido']
            disponiveis={r[0] for r in con.execute('DESCRIBE silver').fetchall()}
            colunas += [c for c in ('arquivo_origem','registro_origem') if c in disponiveis]
            con.execute('CREATE TABLE analitica AS SELECT '+','.join(colunas)+
                        f' FROM silver WHERE ano_origem BETWEEN {int(ano_inicio)} AND {int(ano_fim)}')
            con.execute(f"""CREATE VIEW enriquecida AS SELECT *,
                NOT registro_invalido AND NOT duplicado_excedente AND valor_de_venda>0
                    AND data_coleta IS NOT NULL AS elegivel_preco,
                date_trunc('month',data_coleta)::DATE AS competencia,
                coalesce(nullif(trim(bandeira),''),'SEM INFORMACAO') AS bandeira_analise,
                CASE WHEN NOT registro_invalido AND NOT duplicado_excedente
                  AND NOT preco_compra_invalido AND valor_de_compra>0 AND valor_de_venda>0
                  AND data_coleta BETWEEN DATE '2018-01-01' AND DATE '2020-08-31'
                  THEN 100.0*(valor_de_venda-valor_de_compra)/valor_de_compra END AS acrescimo_compra_venda_pct,
                CASE WHEN NOT registro_invalido AND NOT duplicado_excedente
                  AND NOT preco_compra_invalido AND valor_de_compra>0 AND valor_de_venda>0
                  AND data_coleta BETWEEN DATE '2018-01-01' AND DATE '2020-08-31'
                  THEN valor_de_venda-valor_de_compra END AS diferenca_venda_compra_unitaria
                FROM analitica""")
            con.execute('CREATE VIEW validos AS SELECT * FROM enriquecida WHERE elegivel_preco')
            total=con.execute('SELECT count(*) FROM enriquecida').fetchone()[0]
            if not total:
                raise ValueError('Nenhum registro no período selecionado.')
            # Escrita sequencial por ano: evita centenas de escritores/buffers de partição.
            anos=[r[0] for r in con.execute('SELECT DISTINCT ano_origem FROM enriquecida ORDER BY ano_origem').fetchall()]
            for ano in anos:
                progresso(f'Salvando observações analíticas de {ano} no disco local')
                destino=gold/'observacoes_enriquecidas'/f'ano_origem={ano}'
                destino.mkdir(parents=True,exist_ok=True)
                con.execute(f"COPY (SELECT * FROM enriquecida WHERE ano_origem={int(ano)}) TO {lit(str(destino/'parte.parquet'))} (FORMAT PARQUET,COMPRESSION SNAPPY)")

            def tabela(nome,sql):
                progresso('Calculando tabela: '+nome)
                con.execute(f'CREATE TABLE {nome} AS '+sql)
                con.execute(f"COPY {nome} TO {lit(str(gold/(nome+'.parquet')))} (FORMAT PARQUET,COMPRESSION ZSTD)")
                df=con.execute(f'SELECT * FROM {nome}').fetchdf()
                df.to_csv(saida/(nome+'.csv'),index=False,encoding='utf-8-sig')
                tabelas[nome]=str(gold/(nome+'.parquet'))
                return df

            anual=tabela('precos_uf_ano',f"""WITH a AS (
                SELECT year(data_coleta)::INTEGER AS ano,produto,unidade_de_medida,estado_sigla,
                  avg(valor_de_venda)::DOUBLE AS preco_medio_uf,median(valor_de_venda)::DOUBLE AS preco_mediano,
                  count(*) AS observacoes FROM validos GROUP BY ALL HAVING count(*)>={int(min_observacoes)}),
                b AS (SELECT *,lag(ano) OVER w AS ano_anterior,lag(preco_medio_uf) OVER w AS preco_anterior,
                  max(CASE WHEN ano={int(ano_inicio)} THEN preco_medio_uf END) OVER
                  (PARTITION BY produto,unidade_de_medida,estado_sigla) AS preco_base FROM a
                  WINDOW w AS (PARTITION BY produto,unidade_de_medida,estado_sigla ORDER BY ano))
                SELECT *,CASE WHEN ano=ano_anterior+1 THEN 100*(preco_medio_uf/preco_anterior-1) END AS variacao_anual_pct,
                  100*(preco_medio_uf/nullif(preco_base,0)-1) AS aumento_desde_base_pct FROM b ORDER BY ano,produto,estado_sigla""")
            nacional=tabela('media_nacional',f"""WITH painel AS (
                SELECT produto,unidade_de_medida,estado_sigla FROM precos_uf_ano GROUP BY ALL
                HAVING count(DISTINCT ano)={ano_fim-ano_inicio+1}),
                a AS (SELECT ano,produto,unidade_de_medida,avg(preco_medio_uf) AS preco_medio_nacional,
                  count(*) AS ufs_painel FROM precos_uf_ano JOIN painel USING(produto,unidade_de_medida,estado_sigla) GROUP BY ALL),
                b AS (SELECT *,max(CASE WHEN ano={ano_inicio} THEN preco_medio_nacional END)
                  OVER(PARTITION BY produto,unidade_de_medida) AS preco_base FROM a)
                SELECT *,100*(preco_medio_nacional/preco_base-1) AS aumento_desde_base_pct FROM b ORDER BY ano,produto""")
            comparacao=tabela('etanol_gasolina',"""WITH pares AS (SELECT e.ano,e.estado_sigla,
                e.preco_medio_uf AS etanol,g.preco_medio_uf AS gasolina FROM precos_uf_ano e
                JOIN precos_uf_ano g USING(ano,estado_sigla,unidade_de_medida)
                WHERE e.produto='ETANOL' AND g.produto='GASOLINA'),
                a AS (SELECT estado_sigla FROM pares GROUP BY estado_sigla
                  HAVING count(DISTINCT ano)="""+str(ano_fim-ano_inicio+1)+"""),
                b AS (SELECT ano,avg(etanol) AS media_etanol,avg(gasolina) AS media_gasolina,
                  count(*) AS ufs_comparaveis FROM pares JOIN a USING(estado_sigla) GROUP BY ano)
                SELECT *,100*(media_gasolina-media_etanol)/media_gasolina AS etanol_mais_barato_pct FROM b ORDER BY ano""")
            bandeiras=tabela('precos_bandeira',f"""SELECT produto,unidade_de_medida,bandeira_analise,
                avg(valor_de_venda)::DOUBLE AS preco_medio,median(valor_de_venda)::DOUBLE AS preco_mediano,
                count(*) AS observacoes FROM validos WHERE year(data_coleta)={ano_destaque}
                  AND estado_sigla={lit(uf)} AND produto IN ('GASOLINA','ETANOL') GROUP BY ALL
                  HAVING count(*)>={int(min_observacoes)} ORDER BY produto,preco_medio""")
            markup=tabela('acrescimo_por_bandeira',f"""SELECT produto,unidade_de_medida,bandeira_analise,
                count(*) AS pares_validos,avg(valor_de_compra)::DOUBLE AS compra_media,
                avg(valor_de_venda)::DOUBLE AS venda_media,
                100*(avg(valor_de_venda)/avg(valor_de_compra)-1) AS acrescimo_sobre_compra_pct,
                avg(acrescimo_compra_venda_pct) AS media_acrescimos_individuais_pct
                FROM enriquecida WHERE acrescimo_compra_venda_pct IS NOT NULL AND estado_sigla={lit(uf)}
                GROUP BY ALL HAVING count(*)>={int(min_observacoes)} ORDER BY produto,acrescimo_sobre_compra_pct""")
            cobertura=tabela('cobertura_anual',"""WITH a AS (SELECT ano_origem AS ano,count(*) AS registros,
                count(DISTINCT cnpj_revenda) AS cnpjs_observados FROM enriquecida GROUP BY ano_origem),
                b AS (SELECT *,lag(ano) OVER(ORDER BY ano) AS ano_anterior,
                lag(registros) OVER(ORDER BY ano) AS registros_anteriores FROM a)
                SELECT *,CASE WHEN ano=ano_anterior+1 THEN 100.0*(registros-registros_anteriores)/registros_anteriores END
                AS crescimento_registros_pct FROM b ORDER BY ano""")
            caixas=tabela('dispersao_gasolina',f"""WITH q AS (SELECT estado_sigla,count(*) AS observacoes,
                quantile_cont(valor_de_venda,0.25)::DOUBLE AS q1,median(valor_de_venda)::DOUBLE AS mediana,
                quantile_cont(valor_de_venda,0.75)::DOUBLE AS q3 FROM validos WHERE produto='GASOLINA'
                AND year(data_coleta)={ano_destaque} GROUP BY estado_sigla HAVING count(*)>={int(min_observacoes)})
                SELECT q.*,q3-q1 AS iqr,min(v.valor_de_venda) FILTER(WHERE v.valor_de_venda>=q1-1.5*(q3-q1))::DOUBLE AS limite_inferior,
                max(v.valor_de_venda) FILTER(WHERE v.valor_de_venda<=q3+1.5*(q3-q1))::DOUBLE AS limite_superior,
                count(*) FILTER(WHERE v.valor_de_venda<q1-1.5*(q3-q1) OR v.valor_de_venda>q3+1.5*(q3-q1)) AS extremos
                FROM q JOIN validos v USING(estado_sigla) WHERE v.produto='GASOLINA' AND year(v.data_coleta)={ano_destaque}
                GROUP BY ALL ORDER BY mediana""")
            mensal=tabela('evolucao_mensal',f"""WITH a AS (SELECT competencia,year(data_coleta)::INTEGER AS ano,
                produto,unidade_de_medida,avg(valor_de_venda)::DOUBLE AS preco_medio,count(*) AS observacoes
                FROM validos WHERE estado_sigla={lit(uf)} GROUP BY ALL HAVING count(*)>={int(min_observacoes)}),
                calendario AS (SELECT s.competencia::DATE AS competencia,year(s.competencia)::INTEGER AS ano,
                  p.produto,p.unidade_de_medida FROM generate_series(DATE '{ano_inicio}-01-01',
                  DATE '{ano_fim}-12-01',INTERVAL '1 month') s(competencia)
                  CROSS JOIN (SELECT DISTINCT produto,unidade_de_medida FROM a) p),
                preenchido AS (SELECT c.*,a.preco_medio,a.observacoes FROM calendario c
                  LEFT JOIN a USING(competencia,ano,produto,unidade_de_medida)),
                b AS (SELECT *,lag(competencia) OVER w AS mes_anterior,lag(preco_medio) OVER w AS preco_anterior
                FROM preenchido WINDOW w AS(PARTITION BY produto,unidade_de_medida ORDER BY competencia))
                SELECT *,CASE WHEN date_diff('month',mes_anterior,competencia)=1 THEN
                  100*(preco_medio/preco_anterior-1) END AS variacao_mensal_pct FROM b ORDER BY competencia,produto""")
            extremos=tabela('maiores_variacoes_mensais',"""SELECT *,
                dense_rank() OVER(PARTITION BY ano,produto,unidade_de_medida ORDER BY variacao_mensal_pct DESC) AS ordem_alta,
                dense_rank() OVER(PARTITION BY ano,produto,unidade_de_medida ORDER BY variacao_mensal_pct) AS ordem_queda
                FROM evolucao_mensal WHERE variacao_mensal_pct IS NOT NULL
                QUALIFY ordem_alta=1 OR ordem_queda=1""")
            qualidade=tabela('qualidade_anual',"""SELECT ano_origem AS ano,count(*) AS total_bronze,
                count(*) FILTER(WHERE NOT registro_invalido) AS validos_apos_tratamento,
                count(*) FILTER(WHERE elegivel_preco) AS validos_sem_duplicados,
                100.0*count(*) FILTER(WHERE elegivel_preco)/count(*) AS aptos_pct
                FROM enriquecida GROUP BY ano_origem ORDER BY ano""")

    def salvar(nome,fig,df):
        progresso('Gerando gráfico: '+nome)
        if df.empty:
            status[nome]='Sem dados suficientes para o filtro; nenhuma estimativa criada.'
            fig=go.Figure().add_annotation(text=status[nome],x=.5,y=.5,showarrow=False)
        else:
            status[nome]='gerado'
        fig.update_layout(template='plotly_white',font=dict(size=13),margin=dict(t=100))
        rotulos={'ano':'Ano','competencia':'Mês da coleta','estado_sigla':'UF','produto':'Combustível',
            'bandeira_analise':'Bandeira','preco_medio':'Preço médio (R$/unidade)',
            'aumento_desde_base_pct':'Variação desde o ano-base (%)',
            'etanol_mais_barato_pct':'Quanto o etanol custa menos (%)',
            'acrescimo_sobre_compra_pct':'Acréscimo sobre compra (%)',
            'crescimento_registros_pct':'Crescimento de registros (%)','registros':'Registros'}
        for eixo in list(fig.select_xaxes())+list(fig.select_yaxes()):
            if eixo.title.text in rotulos:
                eixo.title.text=rotulos[eixo.title.text]
        if fig.layout.legend.title.text in rotulos:
            fig.layout.legend.title.text=rotulos[fig.layout.legend.title.text]
        fig=preparar_figura_json(fig)
        fig.write_html(saida/(nome+'.html'),include_plotlyjs='directory',full_html=True)
        fig.write_json(saida/(nome+'.plotly.json'))
        graficos[nome]=str(saida/(nome+'.plotly.json'))

    salvar('01_aumento_nacional',px.line(nacional,x='ano',y='aumento_desde_base_pct',color='produto',line_dash='unidade_de_medida',markers=True,
        hover_data=['preco_medio_nacional','ufs_painel'],title=f'Preço médio entre UFs: variação nominal desde {ano_inicio} (%)'),nacional)
    salvar('02_etanol_gasolina',px.bar(comparacao,x='ano',y='etanol_mais_barato_pct',hover_data=['media_etanol','media_gasolina','ufs_comparaveis'],
        title='Quanto o etanol custa menos que a gasolina? (%)'),comparacao)
    # Um mapa por produto/unidade, com anos selecionáveis e escala fixa entre anos.
    for (produto,unidade),df in anual.groupby(['produto','unidade_de_medida']):
        df=df.copy(); df['codigo_uf']=df.estado_sigla.map(UF_COD)
        df['ano_mapa']=df.ano.astype(str)
        slug=''.join(c if c.isalnum() else '_' for c in produto+'_'+unidade)
        for numero,valor,titulo in [('03','preco_medio_uf','Preço médio'),('04','variacao_anual_pct','Variação sobre o ano anterior (%)')]:
            d=df.dropna(subset=[valor]); limites=(float(d[valor].min()),float(d[valor].max())) if len(d) else (0,1)
            if numero=='04' and len(d):
                alcance=max(abs(limites[0]),abs(limites[1])) or 1
                limites=(-alcance,alcance)
            fig=px.choropleth_map(d,geojson=geometria,featureidkey='properties.codarea',locations='codigo_uf',color=valor,
                animation_frame='ano_mapa',hover_name='estado_sigla',hover_data=['observacoes'],range_color=limites,
                map_style='white-bg',center={'lat':-14,'lon':-53},zoom=2.4,height=650,
                color_continuous_scale='RdBu_r' if numero=='04' else 'Viridis',title=f'{titulo} — {produto} ({unidade})') if len(d) else go.Figure()
            if len(d):
                fig.update_layout(map=dict(layers=[
                    dict(source=geometria,sourcetype='geojson',type='fill',color='#dddddd',below='traces'),
                    dict(source=geometria,sourcetype='geojson',type='line',color='#777777',line=dict(width=.5),below='traces'),
                ]))
                fig.update_layout(title=f'{titulo} — {produto} ({unidade})<br><sup>Cinza: UF sem dados elegíveis no ano selecionado</sup>')
            salvar(numero+'_'+slug,fig,d)
    if anual.empty:
        salvar('03_mapas_precos',go.Figure(),anual)
        salvar('04_mapas_variacao',go.Figure(),anual)
    for produto in ('GASOLINA','ETANOL'):
        df=bandeiras[bandeiras.produto==produto]
        salvar('05_'+produto,px.bar(df,x='preco_medio',y='bandeira_analise',orientation='h',
            hover_data=['observacoes','preco_mediano'],title=f'{produto}: preço médio por bandeira — {uf}, {ano_destaque}').update_yaxes(categoryorder='total ascending'),df)
    salvar('06_acrescimo_compra',px.bar(markup,x='acrescimo_sobre_compra_pct',y='bandeira_analise',color='produto',facet_col='unidade_de_medida',
        barmode='group',orientation='h',hover_data=['pares_validos','compra_media','venda_media'],
        title=f'Acréscimo sobre compra por bandeira — {uf}, 2018–ago/2020 (%); não é lucro líquido') if len(markup) else go.Figure(),markup)
    salvar('07_cobertura',px.bar(cobertura,x='ano',y='crescimento_registros_pct',hover_data=['registros','cnpjs_observados'],
        title='Crescimento anual dos registros da pesquisa (%); não mede consumo'),cobertura)
    caixa=go.Figure(go.Box(x=caixas.estado_sigla,q1=caixas.q1,median=caixas.mediana,q3=caixas.q3,
        lowerfence=caixas.limite_inferior,upperfence=caixas.limite_superior,boxpoints=False,name='Gasolina'))
    caixa.update_layout(title=f'Dispersão da gasolina por UF — {ano_destaque}<br><sup>Quartis exatos; extremos contados na tabela, sem pontos individuais</sup>',yaxis_title='Preço por litro')
    salvar('08_dispersao',caixa,caixas)
    unidades=list(mensal.unidade_de_medida.unique())
    fig=px.line(mensal,x='competencia',y='preco_medio',color='produto',facet_row='unidade_de_medida',markers=True,
        category_orders={'unidade_de_medida':unidades},
        hover_data=['observacoes','variacao_mensal_pct'],title=f'Evolução mensal dos preços — {uf}') if len(mensal) else go.Figure()
    for i,u in enumerate(unidades):
        for coluna,signo,nome,simbolo in [('ordem_alta',1,'Maior alta do ano','triangle-up'),('ordem_queda',-1,'Maior queda do ano','triangle-down')]:
            pontos=extremos[(extremos.unidade_de_medida==u)&(extremos[coluna]==1)&(extremos.variacao_mensal_pct*signo>0)]
            fig.add_trace(go.Scatter(x=pontos.competencia,y=pontos.preco_medio,mode='markers',name=nome,
                marker=dict(symbol=simbolo,size=13,color='black'),showlegend=i==0,
                customdata=pontos[['produto','variacao_mensal_pct']],
                hovertemplate='%{customdata[0]}<br>%{x}<br>Variação: %{customdata[1]:.2f}%<extra>'+nome+'</extra>'),
                row=len(unidades)-i,col=1)
    fig.update_yaxes(matches=None)
    salvar('09_evolucao_mensal',fig,mensal)
    longo=qualidade.melt(id_vars=['ano'],value_vars=['total_bronze','validos_apos_tratamento','validos_sem_duplicados'],var_name='criterio',value_name='registros')
    salvar('10_qualidade',px.bar(longo,x='ano',y='registros',color='criterio',barmode='group',title='Elegibilidade antes/depois do tratamento — linhas mantidas na silver'),longo)
    resumo={'status':'concluido','snapshot_silver':str(snapshot),'gold':str(gold),'pasta':str(saida),
        'ano_inicio':ano_inicio,'ano_fim':ano_fim,'ano_destaque':ano_destaque,'uf':uf,
        'min_observacoes':min_observacoes,'registros':total,'tabelas':tabelas,'graficos':graficos,'status_graficos':status,
        'media_nacional':'média simples das médias das UFs em painel fixo ao longo do período, por produto/unidade',
        'outliers':'mantidos; apenas inválidos e duplicados excedentes excluídos dos preços',
        'mapas':'malha estadual usada só para desenho; não há integração municipal nem consulta de rede'}
    (saida/'resumo.json').write_text(json.dumps(resumo,ensure_ascii=False,indent=2),encoding='utf-8')
    (gold/'resumo.json').write_text(json.dumps(resumo,ensure_ascii=False,indent=2),encoding='utf-8')
    return resumo


def executar_visualizacoes(raiz='/content/drive/MyDrive/Projeto_BigData', snapshot=None,
                          geojson=None, ano_inicio=2018, ano_fim=2025, ano_destaque=2025,
                          uf='SP', memoria='1GB', min_observacoes=30, pasta_trabalho=None):
    """Copia a silver uma vez, calcula localmente e publica as saídas no destino."""
    etapa={'texto':'iniciando','inicio':time.monotonic()}
    parar=threading.Event()

    def progresso(texto):
        etapa.update(texto=texto,inicio=time.monotonic())
        print(f'[{datetime.now():%H:%M:%S}] {texto}',flush=True)

    def heartbeat():
        while not parar.wait(15):
            print(f'  Em execução: {etapa["texto"]} ({int(time.monotonic()-etapa["inicio"])}s nesta etapa)',flush=True)

    thread=threading.Thread(target=heartbeat,daemon=True)
    thread.start()
    try:
        raiz=Path(raiz).resolve()
        progresso('Localizando o snapshot silver concluído')
        if snapshot is None:
            meta=json.loads((raiz/'data/silver/anp/ultima_execucao.json').read_text(encoding='utf-8'))
            if meta.get('status')!='concluido':
                raise ValueError('Selecione uma silver concluída.')
            snapshot=Path(meta['saida'])
            if not snapshot.is_dir():
                snapshot=raiz/'data/silver/anp'/snapshot.name
        snapshot=Path(snapshot).resolve()
        progresso('Listando Parquets da silver')
        arquivos=sorted(snapshot.rglob('*.parquet'))
        if not arquivos:
            raise FileNotFoundError('Snapshot sem Parquets: '+str(snapshot))
        bytes_fonte=sum(p.stat().st_size for p in arquivos)
        with tempfile.TemporaryDirectory(prefix='anp_visualizacoes_',dir=pasta_trabalho) as tmp:
            local=Path(tmp); silver_local=local/'silver'
            print(f'{len(arquivos)} arquivos; {bytes_fonte/1024**3:.2f} GiB de entrada; '
                  f'{shutil.disk_usage(local).free/1024**3:.1f} GiB livres no disco local.',flush=True)
            if shutil.disk_usage(local).free < bytes_fonte*2+256*1024**2:
                raise OSError('Espaço local insuficiente para cópia e processamento. Libere espaço no disco do ambiente.')

            def copiar(origem,destino):
                destino.parent.mkdir(parents=True,exist_ok=True)
                parcial=destino.with_name(destino.name+'.part')
                try:
                    with origem.open('rb') as entrada, parcial.open('wb') as saida:
                        shutil.copyfileobj(entrada,saida,length=8*1024*1024)
                    if parcial.stat().st_size!=origem.stat().st_size:
                        raise OSError('Cópia incompleta: '+str(origem))
                    parcial.replace(destino)
                finally:
                    parcial.unlink(missing_ok=True)

            for i,p in enumerate(arquivos,1):
                progresso(f'Copiando silver para disco local: arquivo {i}/{len(arquivos)} — {p.name}')
                copiar(p,silver_local/p.relative_to(snapshot))
            r=_executar_local(local,snapshot=silver_local,geojson=geojson,ano_inicio=ano_inicio,
                ano_fim=ano_fim,ano_destaque=ano_destaque,uf=uf,memoria=memoria,
                min_observacoes=min_observacoes,progresso=progresso)

            def destino(valor):
                if isinstance(valor,dict):
                    return {k:destino(v) for k,v in valor.items()}
                if isinstance(valor,str) and valor.startswith(str(local)+os.sep):
                    return str(raiz/Path(valor).relative_to(local))
                return valor

            resultado=destino(r)
            resultado['snapshot_silver']=str(snapshot)
            resultado['processamento']='disco local; silver copiada uma vez; gold analítica por ano'
            saidas=[]
            for pasta in (Path(r['gold']),Path(r['pasta'])):
                saidas.extend(p for p in pasta.rglob('*') if p.is_file() and p.name!='resumo.json')
            for i,p in enumerate(sorted(saidas),1):
                progresso(f'Publicando no destino: arquivo {i}/{len(saidas)} — {p.name}')
                copiar(p,raiz/p.relative_to(local))
            # Resumo concluído só é publicado após todas as cópias.
            for pasta in (Path(resultado['gold']),Path(resultado['pasta'])):
                pasta.mkdir(parents=True,exist_ok=True)
                parcial=pasta/'resumo.json.part'
                parcial.write_text(json.dumps(resultado,ensure_ascii=False,indent=2),encoding='utf-8')
                parcial.replace(pasta/'resumo.json')
            progresso('Concluído: gold e gráficos publicados')
            return resultado
    finally:
        parar.set()
        thread.join(timeout=1)


def executar_em_processo(config,script,arquivo_resultado):
    """Mantém o kernel fora do DuckDB e encerra o filho ao interromper a célula."""
    arquivo_resultado=Path(arquivo_resultado)
    arquivo_resultado.parent.mkdir(parents=True,exist_ok=True)
    config_path=arquivo_resultado.with_suffix('.config.json')
    config_path.write_text(json.dumps(config,default=str),encoding='utf-8')
    processo=subprocess.Popen([sys.executable,'-u',str(script),'--config',str(config_path),
        '--resultado',str(arquivo_resultado)],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,
        text=True,encoding='utf-8',errors='replace',bufsize=1,start_new_session=os.name!='nt',
        env={**os.environ,'PYTHONUTF8':'1','PYTHONUNBUFFERED':'1'})
    try:
        with arquivo_resultado.with_suffix('.log').open('w',encoding='utf-8') as log:
            for linha in processo.stdout:
                print(linha,end='',flush=True)
                log.write(linha); log.flush()
        codigo=processo.wait()
        if codigo:
            raise RuntimeError(f'Processamento terminou com código {codigo}. Consulte {arquivo_resultado.with_suffix(".log")}')
        return json.loads(arquivo_resultado.read_text(encoding='utf-8'))
    except BaseException:
        if processo.poll() is None:
            processo.terminate()
            try:
                processo.wait(timeout=5)
            except subprocess.TimeoutExpired:
                processo.kill()
                processo.wait(timeout=5)
        raise
    finally:
        if processo.stdout:
            processo.stdout.close()


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--raiz',default='/content/drive/MyDrive/Projeto_BigData')
    p.add_argument('--snapshot'); p.add_argument('--geojson')
    p.add_argument('--config'); p.add_argument('--resultado')
    args=vars(p.parse_args())
    config=args.pop('config'); resultado_path=args.pop('resultado')
    if config:
        args=json.loads(Path(config).read_text(encoding='utf-8'))
    resultado=executar_visualizacoes(**args)
    if resultado_path:
        Path(resultado_path).write_text(json.dumps(resultado,ensure_ascii=False,indent=2),encoding='utf-8')
        print('Resultado gravado em: '+resultado_path,flush=True)
    else:
        print(json.dumps(resultado,ensure_ascii=False,indent=2))
