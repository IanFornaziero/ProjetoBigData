"""Etapa 2: Bronze HDFS -> Silver PySpark, sem fonte externa."""
import argparse
import csv
import io
import json
import re
import time
import statistics
import hashlib
import shutil
import subprocess
import tempfile
import zipfile
import codecs
import traceback
import unicodedata
from datetime import date, datetime, timezone
from functools import reduce
from pathlib import Path


def snake(s):
    s = ''.join(c for c in unicodedata.normalize('NFKD', s) if not unicodedata.combining(c))
    s = re.sub('[^a-z0-9]+', '_', s.lower()).strip('_')
    return {'cnpj_da_revenda':'cnpj_revenda', 'data_da_coleta':'data_coleta'}.get(s, s)


def salvar(p, dados):
    Path(p).write_text(json.dumps(dados, ensure_ascii=False, indent=2, default=str), encoding='utf-8')


def sha256(p):
    h=hashlib.sha256()
    with Path(p).open('rb') as f:
        for bloco in iter(lambda:f.read(1024*1024),b''):
            h.update(bloco)
    return h.hexdigest()


def encoding_spark(nome):
    """Equivalentes Java dos codecs registrados pelo coletor Python; sem transcodificar."""
    codec=codecs.lookup(nome).name
    nomes={'utf-8':'UTF-8','utf-8-sig':'UTF-8','iso8859-1':'ISO-8859-1','cp1252':'windows-1252'}
    return nomes.get(codec,nome)


def extrair_zip_verificado(arquivo, metadados, pasta, hash_original):
    """Extrai somente os CSVs inventariados, sem usar caminhos internos do ZIP."""
    if sha256(arquivo)!=hash_original:
        raise ValueError('Hash do ZIP original diverge do manifesto.')
    with zipfile.ZipFile(arquivo) as z:
        membros=[m for m in z.infolist() if not m.is_dir() and m.filename.lower().endswith('.csv')]
        esperados={c['membro']:c for c in metadados}
        if len(esperados)!=len(metadados) or len({m.filename for m in membros})!=len(membros) or set(esperados)!={m.filename for m in membros}:
            raise ValueError('Membros CSV do ZIP divergem do manifesto ou têm nomes duplicados.')
        resultado=[]
        for membro in membros:
            destino=Path(pasta)/(hashlib.sha256(membro.filename.encode()).hexdigest()+'.csv')
            with z.open(membro) as entrada, destino.open('wb') as saida:
                shutil.copyfileobj(entrada,saida,length=1024*1024)
            # A leitura completa também verifica o CRC do membro pelo zipfile.
            if sha256(destino)!=esperados[membro.filename]['csv_sha256']:
                raise ValueError('Hash do CSV extraído diverge do manifesto: '+membro.filename)
            resultado.append((esperados[membro.filename],destino))
        return resultado


def preparar_fontes(spark, fontes, temporario, rel):
    """ZIP original -> disco do driver -> CSV no HDFS temporário compartilhado."""
    fs=spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
    path=spark._jvm.org.apache.hadoop.fs.Path
    preparadas=[]
    for r in fontes:
        stream=fs.open(path(r['hdfs_arquivo']))
        try:
            zipado=stream.read()==80 and stream.read()==75
        finally:
            stream.close()
        if zipado:
            print('Preparando ZIP para leitura Spark:',r['recurso_id'],flush=True)
            with tempfile.TemporaryDirectory(prefix='anp_silver_zip_') as tmp:
                original=Path(tmp)/'original.zip'
                subprocess.run(['hdfs','dfs','-get',r['hdfs_arquivo'],str(original)],check=True,timeout=300)
                extraidos=extrair_zip_verificado(original,r['csvs'],tmp,r['download']['sha256'])
                pasta=temporario+'/'+hashlib.sha256(r['hdfs_arquivo'].encode()).hexdigest()
                fs.mkdirs(path(pasta))
                for meta,local in extraidos:
                    alvo=pasta+'/'+local.name
                    subprocess.run(['hdfs','dfs','-put',str(local),alvo],check=True,timeout=300)
                    preparadas.append({**r,'hdfs_original':r['hdfs_arquivo'],'hdfs_arquivo':alvo,'csvs':[meta]})
        else:
            if not r['hdfs_arquivo'].lower().endswith('.csv') or len(r['csvs'])!=1:
                raise ValueError('Arquivo não é CSV direto nem ZIP reconhecido: '+r['recurso_id'])
            preparadas.append(r)
        salvar(rel/'fontes_leitura.json',preparadas)
    return preparadas


def transformar(raw, referencia):
    from pyspark.sql import functions as F, Window
    originais = [c for c in raw.columns if not c.startswith('_') and c not in ('ano_origem','semestre_origem','arquivo_origem')]
    raw = raw.withColumn('_hash_original', F.sha2(F.to_json(F.struct(*[F.col(c) for c in originais+['_corrupt_record']])),256))
    for c in originais:
        raw = raw.withColumn(c, F.when(F.upper(F.trim(F.col(c))).isin('', 'NA','N/A','NULL','NAN','NONE'), F.lit(None)).otherwise(F.trim(F.col(c))))
    for c in ('estado_sigla','regiao_sigla','municipio','produto','bandeira'):
        if c in raw.columns:
            raw = raw.withColumn(c, F.upper(F.col(c)))
    for c in ('valor_de_compra','regiao_sigla'):
        if c not in raw.columns:
            raw = raw.withColumn(c, F.lit(None).cast('string'))
    for c in ('data_coleta','valor_de_venda','valor_de_compra'):
        raw = raw.withColumnRenamed(c,c+'_original')
    raw = raw.withColumn('data_coleta', F.when(F.col('data_coleta_original').rlike(r'^\d{2}/\d{2}/\d{4}$'), F.to_date('data_coleta_original','dd/MM/yyyy')))
    for c in ('valor_de_venda','valor_de_compra'):
        raw = raw.withColumn(c, F.when(F.col(c+'_original').rlike(r'^[+-]?[0-9]+([,.][0-9]{1,4})?$'), F.regexp_replace(c+'_original',',','.').cast('decimal(18,4)')))
    regioes = {'N':'AC AP AM PA RO RR TO','NE':'AL BA CE MA PB PE PI RN SE','CO':'DF GO MT MS','SE':'ES MG RJ SP','S':'PR RS SC'}
    nomes = {'N':'NORTE','NE':'NORDESTE','CO':'CENTRO-OESTE','SE':'SUDESTE','S':'SUL'}
    mapping = {uf:r for r,ufs in regioes.items() for uf in ufs.split()}
    mapa = F.create_map(*[F.lit(x) for pair in mapping.items() for x in pair])
    mapa_nome = F.create_map(*[F.lit(x) for pair in nomes.items() for x in pair])
    raw = raw.withColumn('regiao_calculada', mapa[F.col('estado_sigla')]).withColumn('regiao_nome', mapa_nome[F.col('regiao_calculada')])
    flags = {
        'estrutura_irregular':F.col('_corrupt_record').isNotNull(),
        'data_invalida':F.col('data_coleta_original').isNotNull() & F.col('data_coleta').isNull(),
        'data_futura':F.col('data_coleta') > F.lit(referencia).cast('date'),
        'data_fora_ano_origem':F.year('data_coleta') != F.col('ano_origem'),
        'data_fora_semestre_origem':(F.when(F.month('data_coleta')>6,2).otherwise(1) != F.col('semestre_origem')) & F.col('data_coleta').isNotNull(),
        'uf_invalida':F.col('estado_sigla').isNull() | ~F.col('estado_sigla').isin(*mapping),
        'regiao_inconsistente':F.col('regiao_sigla').isNotNull() & (F.col('regiao_sigla') != F.col('regiao_calculada')),
    }
    for c, flag in [('valor_de_venda','preco_venda_invalido'),('valor_de_compra','preco_compra_invalido')]:
        flags[flag] = F.col(c+'_original').isNotNull() & (F.col(c).isNull() | (F.col(c)<=0))
    for c, expr in flags.items():
        raw = raw.withColumn(c,F.coalesce(expr,F.lit(False)))
    invalido = reduce(lambda a,b:a|b,[F.col(c) for c in flags if c != 'regiao_inconsistente'] + [F.col(c).isNull() for c in ('data_coleta','valor_de_venda','produto','unidade_de_medida')])
    raw = raw.withColumn('registro_invalido',invalido)
    raw = raw.withColumn('data_coleta',F.when(~(F.col('data_invalida')|F.col('data_futura')),F.col('data_coleta')))
    for c, flag in [('valor_de_venda','preco_venda_invalido'),('valor_de_compra','preco_compra_invalido')]:
        raw = raw.withColumn(c,F.when(~F.col(flag),F.col(c)))
    w = Window.partitionBy('ano_origem','_hash_original').orderBy('arquivo_origem')
    raw = raw.withColumn('duplicado_excedente',F.row_number().over(w)>1)
    return (raw.withColumn('ano',F.coalesce(F.year('data_coleta'),F.col('ano_origem')).cast('smallint'))
            .withColumn('mes',F.month('data_coleta').cast('tinyint'))
            .withColumn('uf_particao',F.coalesce('estado_sigla',F.lit('UF_AUSENTE'))))


def executar(a, rel, resumo):
    from pyspark.sql import SparkSession, functions as F, types as T
    from pyspark import StorageLevel
    eventos = rel/'eventos'; eventos.mkdir()
    spark = (SparkSession.builder.appName('ANP-Parte2-Silver')
             .config('spark.eventLog.enabled','true').config('spark.eventLog.dir',eventos.resolve().as_uri())
             .config('spark.eventLog.compress','false').config('spark.sql.ansi.enabled','false')
             .config('spark.sql.legacy.timeParserPolicy','CORRECTED')
             .config('spark.sql.csv.parser.columnPruning.enabled','false').getOrCreate())
    temporario='/datalake/temporario/anp_silver/execucao='+rel.name
    try:
        if spark.sparkContext.master != 'yarn':
            raise ValueError('Execute sobre YARN, não local[*].')
        resumo.update(spark=spark.version, application_id=spark.sparkContext.applicationId,
                      configuracao=dict(spark.sparkContext.getConf().getAll()))
        salvar(rel/'resumo.json',resumo)
        manifesto = json.loads(Path(a.manifesto).read_text(encoding='utf-8'))
        fontes = [r for r in manifesto if r['recurso_id']!='ca-2014-01' and (not a.anos or r['ano'] in a.anos)]
        if not fontes or any(r['status']!='concluido' for r in fontes):
            raise ValueError('Seleção vazia ou manifesto incompleto.')
        encodings=[]
        for r in fontes:
            for c in r['csvs']:
                enc=encoding_spark(c['encoding'])
                if not spark._jvm.java.nio.charset.Charset.isSupported(enc):
                    raise ValueError(f"Charset não suportado pela JVM: {r['recurso_id']} / {c['encoding']} -> {enc}")
                encodings.append({'recurso_id':r['recurso_id'],'python':c['encoding'],'spark':enc})
        salvar(rel/'codificacoes.json',encodings)
        salvar(rel/'fontes.json',{'incluidas':fontes,'exclusao':'ca-2014-01: ZIP com extensão CSV; excluído por decisão do autor'})
        if not a.destino_base.startswith('/datalake/') or '..' in a.destino_base.split('/'):
            raise ValueError('Destino deve ficar em /datalake/, sem ..')
        saida = a.destino_base.rstrip('/')+'/execucao='+rel.name
        resumo.update(saida=saida, linhas_esperadas=sum(c['linhas'] for r in fontes for c in r['csvs']))
        arquivos = []
        for r in preparar_fontes(spark,fontes,temporario,rel):
            cab = r['csvs'][0]['colunas']
            nomes = [snake(c) for c in cab]
            if len(set(nomes))!=len(nomes) or not {'data_coleta','estado_sigla','produto','valor_de_venda','unidade_de_medida'}<=set(nomes):
                raise ValueError('Cabeçalho inválido: '+r['recurso_id'])
            # O manifesto antigo pode conter texto binário contado como CSV.
            fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
            stream = fs.open(spark._jvm.org.apache.hadoop.fs.Path(r['hdfs_arquivo']))
            try:
                if stream.read()==80 and stream.read()==75:
                    raise ValueError('Assinatura ZIP em arquivo CSV: '+r['recurso_id'])
            finally:
                stream.close()
            arquivos.append((r,cab,nomes))

        def ler(item, inferir=False):
            r,cab,nomes = item
            enc = encoding_spark(r['csvs'][0]['encoding'])
            leitor = (spark.read.option('header','true').option('sep',';').option('encoding',enc)
                      .option('multiLine','true').option('mode','PERMISSIVE')
                      .option('columnNameOfCorruptRecord','_corrupt_record').option('enforceSchema','false'))
            if inferir:
                df = leitor.option('inferSchema','true').csv(r['hdfs_arquivo'])
                campos = df.columns
            else:
                schema = T.StructType([T.StructField(c,T.StringType(),True) for c in cab]+[T.StructField('_corrupt_record',T.StringType(),True)])
                df = leitor.schema(schema).csv(r['hdfs_arquivo'])
                df = df.toDF(*nomes,'_corrupt_record')
                campos = nomes
            # O inventário exclui registros totalmente vazios; mantém malformed.
            nao_vazio = reduce(lambda x,y:x|y,[F.coalesce(F.length(F.trim(F.col(c).cast('string')))>0,F.lit(False)) for c in campos])
            if '_corrupt_record' in df.columns:
                nao_vazio = nao_vazio | F.col('_corrupt_record').isNotNull()
            return df.where(nao_vazio)

        # Mesmo recorte em cada repetição; ações leem todos os campos, não só count otimizado.
        tempos=[]
        for rep in range(a.repeticoes+1):
            for inferir in ((False,True) if rep%2==0 else (True,False)):
                spark.catalog.clearCache(); t=time.perf_counter(); n=0
                for item in arquivos:
                    print(f"Leitura {'inferida' if inferir else 'explícita'}; repetição {rep}; recurso {item[0]['recurso_id']}; charset {encoding_spark(item[0]['csvs'][0]['encoding'])}",flush=True)
                    df=ler(item,inferir)
                    n+=df.select(F.xxhash64(*df.columns).alias('h')).agg(F.count('*'),F.sum('h')).first()[0]
                tempos.append({'repeticao':rep,'aquecimento':rep==0,'modo':'inferido' if inferir else 'explicito','segundos':time.perf_counter()-t,'linhas':n})
                salvar(rel/'tempos_leitura.json',tempos)
        salvar(rel/'comparacao_schema.json',[
            {'modo':modo,'repeticoes_validas':a.repeticoes,
             'mediana_s':statistics.median(t['segundos'] for t in tempos if t['modo']==modo and not t['aquecimento']),
             'desvio_padrao_s':statistics.stdev([t['segundos'] for t in tempos if t['modo']==modo and not t['aquecimento']]) if a.repeticoes>1 else None}
            for modo in ('explicito','inferido')])
        metricas=[]; total=0
        for ano in sorted({r['ano'] for r in fontes}):
            print('Processando ano',ano,flush=True)
            dfs=[]
            for item in arquivos:
                r,_,_=item
                if r['ano']==ano:
                    dfs.append(ler(item).withColumn('arquivo_origem',F.lit(r.get('hdfs_original',r['hdfs_arquivo'])))
                               .withColumn('ano_origem',F.lit(ano)).withColumn('semestre_origem',F.lit(r['semestre'])))
            raw=reduce(lambda x,y:x.unionByName(y,allowMissingColumns=True),dfs)
            esperado=sum(c['linhas'] for r in fontes if r['ano']==ano for c in r['csvs'])
            tipado=transformar(raw,a.data_referencia).persist(StorageLevel.DISK_ONLY)
            tipado.createOrReplaceTempView('tipado')
            # SQL: quartis exatos, como na Parte 1. Não remove nem limita outliers.
            limites=spark.sql('''SELECT ano,produto,estado_sigla,unidade_de_medida,count(*) n,
                percentile(valor_de_venda,0.25) q1,percentile(valor_de_venda,0.75) q3
                FROM tipado WHERE NOT registro_invalido AND NOT duplicado_excedente
                GROUP BY ano,produto,estado_sigla,unidade_de_medida''')
            silver=tipado.join(limites,['ano','produto','estado_sigla','unidade_de_medida'],'left')
            silver=silver.withColumn('outlier_preco_iqr',F.coalesce((F.col('n')>=30)&(F.col('q3')>F.col('q1'))&~F.col('registro_invalido')&((F.col('valor_de_venda')<F.col('q1')-1.5*(F.col('q3')-F.col('q1')))|(F.col('valor_de_venda')>F.col('q3')+1.5*(F.col('q3')-F.col('q1')))),F.lit(False))).drop('n','q1','q3','_hash_original')
            if ano==min(r['ano'] for r in fontes):
                (rel/'plano_execucao.txt').write_text(silver._jdf.queryExecution().toString(),encoding='utf-8')
                salvar(rel/'schema.json',json.loads(silver.schema.json()))
            # Destino intermediário isolado: falhas nunca publicam snapshot completo.
            silver.repartition(8,'ano','uf_particao').write.mode('append').partitionBy('ano','uf_particao').option('compression','zstd').parquet(saida)
            tipado.unpersist()
            validado=spark.read.parquet(saida).where(F.col('ano_origem')==ano)
            linhas=validado.count()
            if linhas!=esperado:
                raise ValueError(f'Contagem divergente em {ano}: CSV={esperado}, Silver={linhas}')
            total+=linhas
            part=[r.asDict() for r in validado.groupBy('ano','uf_particao').count().collect()]
            nulos=validado.agg(*[F.sum(F.col(c).isNull().cast('long')).alias(c) for c in validado.columns]).first().asDict()
            flags=[c for c,t in validado.dtypes if t=='boolean']
            qualidade=validado.agg(*[F.sum(F.col(c).cast('long')).alias(c) for c in flags]).first().asDict()
            metricas.append({'ano_origem':ano,'linhas':linhas,'particoes':part,'nulos':nulos,'qualidade':qualidade})
            salvar(rel/'validacao.json',metricas)
        resumo.update(linhas_silver=total, comparacao_parte1='pendente: cópia Parquet não informada')
        salvar(rel/'log_limpeza.json',{
            'politica':'Preservar linhas; sem imputação, sem remoção de duplicados ou outliers',
            'tipos':'DATE; DECIMAL(18,4); CNPJ e CEP STRING; ano SMALLINT e mes TINYINT',
            'ausencias':'trim e marcadores NA/N/A/NULL/NAN/NONE/vazio -> null',
            'duplicados':'Exatos por valores originais dentro do ano; hash SHA-256 e row_number',
            'outliers':'Quartis exatos por ano/produto/UF/unidade; IQR 1,5; n>=30; IQR>0',
            'geografia':'Mapeamento fixo UF/região; sem integração IBGE',
            'efeitos_por_ano':'validacao.json',
            'exclusao':'ca-2014-01',
        })
        if a.parte1:
            anterior=spark.read.option('recursiveFileLookup','true').option('pathGlobFilter','*.parquet').parquet(a.parte1)
            ref=anterior.groupBy('ano_origem','semestre_origem').count().withColumnRenamed('count','parte1')
            novo=spark.read.parquet(saida).groupBy('ano_origem','semestre_origem').count().withColumnRenamed('count','parte2')
            anos=[r[0] for r in ref.select('ano_origem').distinct().collect()]
            comp=ref.join(novo.where(F.col('ano_origem').isin(anos)),['ano_origem','semestre_origem'],'full').fillna(0,subset=['parte1','parte2'])
            comp=comp.withColumn('diferenca',F.col('parte2')-F.col('parte1'))
            salvar(rel/'comparacao_parte1.json',[r.asDict() for r in comp.collect()])
            if comp.where('diferenca <> 0').count():
                raise ValueError('Totais divergentes no recorte comum da Parte 1.')
            resumo['comparacao_parte1']='totais por ano/semestre conferidos no recorte comum'
        # Bytes lógicos, não multiplicados pela replicação.
        fs=spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
        resumo['bytes_silver']=fs.getContentSummary(spark._jvm.org.apache.hadoop.fs.Path(saida)).getLength()
        fs.create(spark._jvm.org.apache.hadoop.fs.Path(saida+'/_ETAPA2_CONCLUIDA')).close()
    finally:
        try:
            fs=spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
            caminho=spark._jvm.org.apache.hadoop.fs.Path(temporario)
            if fs.exists(caminho) and not fs.delete(caminho,True):
                raise OSError('HDFS não confirmou remoção de '+temporario)
            resumo['limpeza_temporarios']='concluida'
        except Exception as exc:
            resumo['limpeza_temporarios']='falhou: '+str(exc)
        spark.stop()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--manifesto',required=True)
    p.add_argument('--relatorios',required=True)
    p.add_argument('--anos',type=int,nargs='+')
    p.add_argument('--repeticoes',type=int,default=5)
    p.add_argument('--data-referencia',default=date.today().isoformat())
    p.add_argument('--parte1',help='Diretório com Parquets da Silver Parte 1 acessível ao Spark, preferencialmente HDFS')
    p.add_argument('--destino-base',default='/datalake/silver/anp')
    a=p.parse_args()
    if a.repeticoes<1:
        p.error('--repeticoes deve ser >=1')
    rel=Path(a.relatorios); rel.mkdir(parents=True,exist_ok=True)
    resumo={'status':'iniciado','inicio_utc':datetime.now(timezone.utc).isoformat(),'argumentos':vars(a)}
    t=time.perf_counter(); salvar(rel/'resumo.json',resumo)
    try:
        executar(a,rel,resumo)
        resumo['status']='concluido'
    except BaseException:
        resumo.update(status='falha',erro=traceback.format_exc())
        raise
    finally:
        resumo['segundos']=time.perf_counter()-t
        salvar(rel/'resumo.json',resumo)


if __name__=='__main__':
    main()
