"""Gold dimensional ANP, catálogo Hive/Spark e dez consultas analíticas."""
import argparse
import json
import re
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path
from string import Template


DESCRICOES={
 'dim_endereco':{'id_endr':'Chave substituta do endereço','logradouro':'Nome da rua','num_rua':'Número como texto; aceita S/N','bairro':'Bairro','complemento':'Complemento'},
 'dim_localidade':{'id_local':'Chave da localização no endereço observado','regiao':'Região calculada a partir da UF','estado':'Sigla da UF','municipio':'Nome informado, sem código IBGE','fk_endr':'FK para dim_endereco'},
 'dim_combustivel':{'id_combustivel':'Chave do par produto/unidade','nome_combustivel':'Produto ANP','unidade_medida':'Unidade; não misturar litro e m³'},
 'dim_revenda':{'id_revenda':'Chave da combinação CNPJ/nome observada','CNPJ_revenda':'Identificador textual do estabelecimento, preserva zeros','nome_revenda':'Nome da revenda; não é valor monetário'},
 'dim_bandeira':{'id_bandeira':'Chave da bandeira observada na pesquisa','nome_bandeira':'Bandeira; ausente fica null'},
 'dim_tempo':{'id_tempo':'Chave da data, incluindo membro de data desconhecida','data':'Data da coleta válida','ano':'Ano civil','mes':'Mês','dia':'Dia do mês','semestre':'Semestre civil'},
 'fato_preco_combustivel':{'id_preco':'Chave única dentro do snapshot; não identifica a mesma linha em execuções diferentes',
 'preco_compra':'DECIMAL; ausente quando ANP não informa','preco_venda':'Preço de venda observado; movido da dimensão do desenho',
 'data_coleta':'Data válida da coleta','fk_combustivel':'FK dim_combustivel','fk_local':'FK dim_localidade','fk_revenda':'FK dim_revenda',
 'fk_bandeira':'FK dim_bandeira','fk_tempo':'FK dim_tempo','ano_origem':'Ano do arquivo; partição física',
 'semestre_origem':'Semestre do arquivo','arquivo_origem':'Caminho Bronze original; rastreabilidade','quantidade_observacoes':'Constante 1; medida aditiva',
 'registro_invalido':'Regra agregada da Silver','duplicado_excedente':'Repetição exata excedente dentro do ano','outlier_preco_iqr':'Indicador; não elimina preços extremos',
 'elegivel_preco':'Registro válido, não duplicado, preço positivo; outliers mantidos',
 'acrescimo_compra_venda_pct':'100*(venda/compra-1) para pares válidos de 2018 até agosto/2020; não é lucro'},
}

METRICAS={
 'ano':'Ano de agrupamento; origem ou data de coleta conforme a consulta',
 'produto':'Nome do combustível; mantém separação entre tipos',
 'unidade_de_medida':'Unidade do preço; não combinar unidades diferentes',
 'estado_sigla':'UF observada na coleta','bandeira':'Bandeira observada; ausência rotulada para análise',
 'competencia':'Primeiro dia do mês da coleta','observacoes':'Quantidade de observações elegíveis no grupo',
 'preco_medio':'Média aritmética do preço de venda no grupo',
 'preco_minimo':'Menor preço elegível','preco_maximo':'Maior preço elegível',
 'preco_medio_nacional':'Média simples das médias das UFs em painel fixo',
 'ufs_painel':'UFs com cobertura em todos os anos solicitados',
 'preco_base':'Preço médio no primeiro ano solicitado',
 'aumento_desde_base_pct':'100*(média atual/média do ano inicial-1)',
 'media_etanol':'Média das médias estaduais do etanol em UFs comparáveis',
 'media_gasolina':'Média das médias estaduais da gasolina em UFs comparáveis',
 'ufs_comparaveis':'Quantidade de UFs do painel comum gasolina/etanol',
 'etanol_mais_barato_pct':'100*(gasolina-etanol)/gasolina; não mede rendimento do motor',
 'ranking_preco':'DENSE_RANK crescente do preço por produto/unidade; empate compartilha posição',
 'ano_anterior':'Ano da observação anterior da série','preco_anterior':'Média anterior na mesma série',
 'variacao_anual_pct':'100*(média atual/anterior-1), somente anos consecutivos',
 'pares_validos':'Observações com compra/venda preenchidas e positivas no período disponível',
 'compra_media':'Média de compra no mesmo conjunto de pares válidos',
 'venda_media':'Média de venda no mesmo conjunto de pares válidos',
 'acrescimo_sobre_compra_pct':'100*(média venda/média compra-1); acréscimo sobre custo, não lucro',
 'registros':'Total de observações da entrada selecionada, incluindo flags de qualidade',
 'registros_anteriores':'Total do ano anterior observado',
 'crescimento_registros_pct':'100*(registros atuais/anteriores-1), apenas anos consecutivos',
 'q1':'Percentil exato 25% do preço','mediana':'Percentil exato 50% do preço','q3':'Percentil exato 75% do preço',
 'iqr':'q3-q1','limite_inferior':'Menor preço dentro da cerca inferior q1-1,5*IQR',
 'limite_superior':'Maior preço dentro da cerca superior q3+1,5*IQR',
 'mes_anterior':'Competência anterior observada','variacao_mensal_pct':'100*(média atual/anterior-1), apenas meses consecutivos',
 'ordem_alta':'Ranking decrescente da variação mensal dentro do ano/produto/unidade',
 'ordem_queda':'Ranking crescente da variação mensal dentro do ano/produto/unidade',
 'total_bronze':'Total de linhas no universo da Silver selecionada; corresponde à Bronze lida, excluindo 2014/1 e vazios',
 'validos_apos_tratamento':'Registros sem flag registro_invalido, ainda incluindo duplicados',
 'aptos_analise':'Registros válidos sem duplicados excedentes, com preço positivo',
 'aptos_pct':'100*aptos_analise/total_bronze',
}


def salvar(p,x):
    Path(p).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str),encoding='utf-8')


def consultas(texto,parametros):
    blocos=re.split(r'(?m)^-- consulta (\d+):[^\n]*\n',texto)
    return [(int(blocos[i]),Template(blocos[i+1]).substitute(parametros).strip().rstrip(';')) for i in range(1,len(blocos),2)]


def construir(spark,a,rel,resumo):
    from pyspark.sql import functions as F
    fs=spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
    path=spark._jvm.org.apache.hadoop.fs.Path
    if not fs.exists(path(a.silver+'/_ETAPA2_CONCLUIDA')):
        raise ValueError('Silver não tem marcador _ETAPA2_CONCLUIDA; snapshot parcial não é aceito.')
    db='anp_gold_'+rel.name.lower()
    saida=a.destino_base.rstrip('/')+'/execucao='+rel.name
    resumo.update(catalogo=db,saida=saida,silver=a.silver)
    spark.sql(f'CREATE DATABASE {db} LOCATION "{saida}"')
    tabelas={}; schemas={}
    def gravar(nome,df,particao=None):
        print('Gravando e registrando',nome,flush=True)
        writer=df.write.mode('errorifexists').option('path',saida+'/'+nome).option('compression','zstd')
        if particao: writer=writer.partitionBy(particao)
        writer.saveAsTable(db+'.'+nome)
        d=spark.table(db+'.'+nome)
        tabelas[nome]={'linhas':d.count(),'local':saida+'/'+nome}
        schemas[nome]=json.loads(d.schema.json())
        salvar(rel/'tabelas.json',tabelas)
        return d
    raw=spark.read.parquet(a.silver)
    anos_disponiveis=sorted(r[0] for r in raw.select('ano_origem').distinct().collect())
    resumo['anos_na_silver']=anos_disponiveis
    faltantes=sorted(set(range(a.ano_inicio,a.ano_fim+1))-set(anos_disponiveis))
    resumo['anos_solicitados_ausentes']=faltantes
    if faltantes: resumo['aviso_recorte']='Silver não cobre todo o intervalo analítico; respostas históricas podem ser parciais ou vazias.'
    for c in ('nome_da_rua','numero_rua','bairro','complemento','revenda','cnpj_revenda','regiao_calculada'):
        if c not in raw.columns: raw=raw.withColumn(c,F.lit(None).cast('string'))
    base=(raw.withColumn('logradouro',F.col('nome_da_rua')).withColumn('num_rua',F.col('numero_rua').cast('string'))
          .withColumn('regiao',F.col('regiao_calculada')).withColumn('estado',F.col('estado_sigla'))
          .withColumn('nome_combustivel',F.col('produto')).withColumn('unidade_medida',F.col('unidade_de_medida'))
          .withColumn('CNPJ_revenda',F.col('cnpj_revenda').cast('string')).withColumn('nome_revenda',F.col('revenda'))
          .withColumn('nome_bandeira',F.col('bandeira')).withColumn('data',F.col('data_coleta')))
    naturais={
        'dim_endereco':('fk_endr',['logradouro','num_rua','bairro','complemento']),
        'dim_localidade':('fk_local',['regiao','estado','municipio','fk_endr']),
        'dim_combustivel':('fk_combustivel',['nome_combustivel','unidade_medida']),
        'dim_revenda':('fk_revenda',['CNPJ_revenda','nome_revenda']),
        'dim_bandeira':('fk_bandeira',['nome_bandeira']),
        'dim_tempo':('fk_tempo',['data'])}
    ids={'dim_endereco':'id_endr','dim_localidade':'id_local','dim_combustivel':'id_combustivel','dim_revenda':'id_revenda','dim_bandeira':'id_bandeira','dim_tempo':'id_tempo'}
    for nome,(fk,cols) in naturais.items():
        # BIGINT técnico determinístico; nulos codificados explicitamente.
        base=base.withColumn(fk,F.xxhash64(F.lit(nome),F.to_json(F.struct(*cols),options={'ignoreNullFields':'false'})))
    base=base.withColumn('id_preco',F.monotonically_increasing_id())
    temporario='/datalake/temporario/anp_gold/execucao='+rel.name
    try:
        # Materializa uma vez para fixar os IDs de observação e não recalcular a Silver.
        base.write.mode('errorifexists').parquet(temporario)
        base=spark.read.parquet(temporario)
        total=base.count()
        for nome,(fk,cols) in naturais.items():
            d=base.select(F.col(fk).alias(ids[nome]),*cols).distinct()
            if nome=='dim_tempo':
                d=d.withColumn('ano',F.year('data').cast('smallint')).withColumn('mes',F.month('data').cast('tinyint')).withColumn('dia',F.dayofmonth('data').cast('tinyint')).withColumn('semestre',F.when(F.col('data').isNotNull(),F.when(F.month('data')<=6,1).otherwise(2)).cast('tinyint'))
            if d.groupBy(ids[nome]).count().where('count>1').limit(1).count():
                raise ValueError('Colisão de chave substituta: '+nome)
            gravar(nome,d)
        elegivel=(~F.col('registro_invalido')&~F.col('duplicado_excedente')&(F.col('valor_de_venda')>0))
        pares=elegivel&(F.col('valor_de_compra')>0)&F.col('data_coleta').between('2018-01-01','2020-08-31')
        fato=base.select('id_preco',F.col('valor_de_compra').alias('preco_compra'),F.col('valor_de_venda').alias('preco_venda'),
            'data_coleta','fk_combustivel','fk_local','fk_revenda','fk_bandeira','fk_tempo',
            'ano_origem','semestre_origem','arquivo_origem','registro_invalido','duplicado_excedente','outlier_preco_iqr',
            F.lit(1).cast('long').alias('quantidade_observacoes'),F.coalesce(elegivel,F.lit(False)).alias('elegivel_preco'),
            F.when(pares,100*(F.col('valor_de_venda')/F.col('valor_de_compra')-1)).cast('double').alias('acrescimo_compra_venda_pct'))
        fato=gravar('fato_preco_combustivel',fato,'ano_origem')
        if tabelas['fato_preco_combustivel']['linhas']!=total or fato.select('id_preco').distinct().count()!=total:
            raise ValueError('Contagem/PK da fato diverge da Silver.')
        validacao={'silver':total,'fato':total,'chaves_estrangeiras':{}}
        for nome,(fk,_) in naturais.items():
            origem=spark.table(db+'.dim_localidade') if nome=='dim_endereco' else fato
            orfaos=origem.join(spark.table(db+'.'+nome),origem[fk]==F.col(ids[nome]),'left_anti').count()
            validacao['chaves_estrangeiras'][nome]=orfaos
            if orfaos: raise ValueError('FK órfã: '+nome)
        salvar(rel/'validacao.json',validacao)
        # O valor da bandeira/localidade da pesquisa está na fato, sem assumir estado atual do posto.
        spark.sql(f'''CREATE VIEW {db}.vw_precos AS SELECT f.*,t.ano,t.mes,
            trunc(f.data_coleta,'MM') competencia,l.estado estado_sigla,l.municipio,l.regiao,
            c.nome_combustivel produto,c.unidade_medida unidade_de_medida,
            coalesce(b.nome_bandeira,'BANDEIRA NÃO INFORMADA') bandeira
            FROM {db}.fato_preco_combustivel f JOIN {db}.dim_tempo t ON f.fk_tempo=t.id_tempo
            JOIN {db}.dim_localidade l ON f.fk_local=l.id_local
            JOIN {db}.dim_combustivel c ON f.fk_combustivel=c.id_combustivel
            JOIN {db}.dim_bandeira b ON f.fk_bandeira=b.id_bandeira''')
        spark.sql(f'CREATE VIEW {db}.vw_validos AS SELECT * FROM {db}.vw_precos WHERE elegivel_preco')
        for nome,cols in [('agg_precos_uf_ano','ano,produto,unidade_de_medida,estado_sigla'),
                          ('agg_precos_mensais','competencia,produto,unidade_de_medida,estado_sigla'),
                          ('agg_precos_bandeira','ano,produto,unidade_de_medida,estado_sigla,bandeira')]:
            gravar(nome,spark.sql(f'''SELECT {cols},count(*) observacoes,avg(preco_venda) preco_medio,
                min(preco_venda) preco_minimo,max(preco_venda) preco_maximo
                FROM {db}.vw_validos GROUP BY {cols} HAVING count(*) >= {a.min_observacoes}'''))
        registro=[]
        for nome in tabelas:
            ddl=spark.sql('SHOW CREATE TABLE '+db+'.'+nome).first()[0]
            registro.append(ddl+';')
        for nome in ('vw_precos','vw_validos'):
            registro.append(spark.sql('SHOW CREATE TABLE '+db+'.'+nome).first()[0]+';')
        (rel/'catalogo.sql').write_text(f'CREATE DATABASE IF NOT EXISTS {db} LOCATION "{saida}";\n'+'\n\n'.join(registro),encoding='utf-8')
        salvar(rel/'schema_gold.json',schemas)
        dicionario(rel,schemas)
        params={'db':db,'inicio':a.ano_inicio,'fim':a.ano_fim,'anos':a.ano_fim-a.ano_inicio+1,'destaque':a.ano_destaque,'uf':a.uf,'minimo':a.min_observacoes}
        sqls=consultas(Path(a.consultas).read_text(encoding='utf-8'),params)
        if len(sqls)!=10: raise ValueError('Esperadas dez consultas analíticas.')
        (rel/'consultas_executadas.sql').write_text('\n\n'.join(f'-- consulta {i:02d}\n{sql};' for i,sql in sqls),encoding='utf-8')
        respostas=[]
        for i,sql in sqls:
            print('Executando consulta',i,flush=True); t=time.perf_counter()
            df=spark.sql(sql)
            if i==1: (rel/'plano_consulta01.txt').write_text(df._jdf.queryExecution().toString(),encoding='utf-8')
            nome=f'consulta_{i:02d}'
            gravar(nome,df)
            # Resultados agregados, limitados: nunca coleta fato inteira no driver.
            rows=spark.table(db+'.'+nome).limit(10001).collect()
            if len(rows)>10000: raise ValueError('Resultado grande para CSV local; consulte o Parquet: '+nome)
            import csv
            with (rel/(nome+'.csv')).open('w',encoding='utf-8-sig',newline='') as f:
                w=csv.writer(f); w.writerow(df.columns); w.writerows([tuple(r) for r in rows])
            respostas.append({'consulta':i,'linhas':len(rows),'segundos':time.perf_counter()-t,'status':'sem_dados_no_recorte' if not rows else 'concluida'})
            salvar(rel/'respostas.json',respostas)
        resumo.update(linhas_fato=total,tabelas=tabelas,bytes_gold=fs.getContentSummary(path(saida)).getLength())
        fs.create(path(saida+'/_ETAPA3_CONCLUIDA')).close()
    finally:
        if fs.exists(path(temporario)) and not fs.delete(path(temporario),True):
            resumo['aviso_temporario']='Não foi possível remover '+temporario


def dicionario(rel,schemas):
    texto=['# Dicionário da Gold ANP','',
           'Uma linha da fato = uma observação da Silver, incluindo flags de qualidade. Preços são não aditivos; quantidade_observacoes é aditiva. Percentuais devem ser recalculados, nunca somados.',
           '','CNPJ, número da rua e identificadores de origem permanecem texto. PK/FK são lógicas: Parquet/Hive não impõe integridade; o pipeline verifica unicidade e referências.',
           '','Chaves de dimensões: BIGINT gerado por xxhash64 com namespace e valores, incluindo nulls; colisões são verificadas. Chaves não são CNPJ, código IBGE nem sequência de cadastro.',
           '','O diagrama fornecido foi preservado com dim_revenda (CNPJ/nome), preço de venda na fato e dim_tempo acrescentada. dim_localidade inclui endereço observado: não representa apenas um município. A relação com endereço torna o esquema um floco de neve.','']
    for nome,schema in schemas.items():
        texto += ['## '+nome,'','| Coluna | Tipo Spark | Descrição |','| --- | --- | --- |']
        for c in schema['fields']:
            desc=DESCRICOES.get(nome,{}).get(c['name'],METRICAS.get(c['name'],'Resultado derivado; fórmula em consultas_executadas.sql'))
            tipo={'long':'BIGINT','integer':'INT','short':'SMALLINT','byte':'TINYINT'}.get(c['type'],str(c['type']).upper())
            texto.append(f"| {c['name']} | `{tipo}` | {desc} |")
        texto.append('')
    (rel/'dicionario_gold.md').write_text('\n'.join(texto),encoding='utf-8')


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--silver',required=True); p.add_argument('--relatorios',required=True)
    p.add_argument('--destino-base',default='/datalake/gold/anp')
    p.add_argument('--consultas',default='/workspace/warehouse/consultas.sql')
    p.add_argument('--ano-inicio',type=int,default=2018); p.add_argument('--ano-fim',type=int,default=2025)
    p.add_argument('--ano-destaque',type=int,default=2025); p.add_argument('--uf',default='SP')
    p.add_argument('--min-observacoes',type=int,default=30)
    a=p.parse_args()
    if a.ano_inicio>a.ano_fim or not re.fullmatch('[A-Z]{2}',a.uf) or a.min_observacoes<1 or not a.destino_base.startswith('/datalake/') or '..' in a.destino_base.split('/'):
        p.error('Recorte, UF, mínimo ou destino inválido.')
    rel=Path(a.relatorios); rel.mkdir(parents=True,exist_ok=True)
    eventos=rel/'eventos'; eventos.mkdir(exist_ok=True)
    resumo={'status':'iniciado','argumentos':vars(a)}; t=time.perf_counter(); spark=None
    salvar(rel/'resumo.json',resumo)
    try:
        from pyspark.sql import SparkSession
        spark=(SparkSession.builder.appName('ANP-Parte2-Gold').enableHiveSupport()
               .config('spark.sql.warehouse.dir','hdfs:///datalake/catalogo/warehouse')
               .config('spark.hadoop.javax.jdo.option.ConnectionURL','jdbc:derby:/workspace/warehouse/metastore_db;create=true')
               .config('spark.eventLog.enabled','true').config('spark.eventLog.compress','false')
               .config('spark.eventLog.dir',eventos.resolve().as_uri()).getOrCreate())
        if spark.sparkContext.master!='yarn': raise ValueError('Execute sobre YARN.')
        resumo.update(spark=spark.version,application_id=spark.sparkContext.applicationId,configuracao=dict(spark.sparkContext.getConf().getAll()))
        construir(spark,a,rel,resumo); resumo['status']='concluido'
    except BaseException:
        resumo.update(status='falha',erro=traceback.format_exc()); raise
    finally:
        if spark: spark.stop()
        resumo['segundos']=time.perf_counter()-t; salvar(rel/'resumo.json',resumo)


if __name__=='__main__': main()
