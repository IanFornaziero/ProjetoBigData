"""Resumos da Gold completa para gráficos sem limiar mínimo ou amostragem."""
import argparse,json,subprocess,sys
from pathlib import Path
sys.path.insert(0,'/workspace')
from spark.gold import salvar
from pyspark.sql import SparkSession
from pyspark import StorageLevel

p=argparse.ArgumentParser(); p.add_argument('--catalogo',required=True); p.add_argument('--saida',required=True); p.add_argument('--relatorios',required=True); a=p.parse_args()
local=Path(a.saida); local.mkdir(parents=True,exist_ok=True)
eventos=Path(a.relatorios)/'eventos'; eventos.mkdir(parents=True,exist_ok=True)
s=(SparkSession.builder.enableHiveSupport().appName('ANP-Painel-Historico-Completo')
 .config('spark.hadoop.javax.jdo.option.ConnectionURL','jdbc:derby:/workspace/warehouse/metastore_db;create=true')
 .config('spark.eventLog.enabled','true').config('spark.eventLog.compress','false').config('spark.eventLog.dir',eventos.resolve().as_uri()).getOrCreate())
dest='/datalake/servico/painel_historico/execucao='+local.name
try:
    bruto=s.table(a.catalogo+'.vw_precos')
    bruto.createOrReplaceTempView('bruto')
    precos=bruto.where('elegivel_preco').persist(StorageLevel.DISK_ONLY); precos.createOrReplaceTempView('p')
    consultas={
      'painel_anual':'''SELECT ano,produto,unidade_de_medida,estado_sigla,count(*) observacoes,sum(preco_venda) soma_preco,avg(preco_venda) preco_medio FROM p GROUP BY ano,produto,unidade_de_medida,estado_sigla''',
      'painel_mensal':'''SELECT ano,competencia,produto,unidade_de_medida,estado_sigla,count(*) observacoes,sum(preco_venda) soma_preco,avg(preco_venda) preco_medio FROM p GROUP BY ano,competencia,produto,unidade_de_medida,estado_sigla''',
      'painel_bandeira':'''SELECT ano,produto,unidade_de_medida,estado_sigla,bandeira,count(*) observacoes,sum(preco_venda) soma_preco,avg(preco_venda) preco_medio FROM p GROUP BY ano,produto,unidade_de_medida,estado_sigla,bandeira''',
      'painel_compra':'''SELECT ano,produto,unidade_de_medida,estado_sigla,bandeira,count(*) observacoes,sum(preco_compra) soma_compra,sum(preco_venda) soma_venda FROM p WHERE preco_compra>0 AND data_coleta BETWEEN DATE '2018-01-01' AND DATE '2020-08-31' GROUP BY ano,produto,unidade_de_medida,estado_sigla,bandeira''',
      'painel_qualidade':'''SELECT ano_origem ano,produto,unidade_de_medida,estado_sigla,count(*) total,sum(CASE WHEN NOT registro_invalido THEN 1 ELSE 0 END) validos,sum(CASE WHEN elegivel_preco THEN 1 ELSE 0 END) aptos FROM bruto GROUP BY ano_origem,produto,unidade_de_medida,estado_sigla''',
      'painel_box':'''WITH q AS(SELECT ano,estado_sigla,unidade_de_medida,count(*) observacoes,percentile(preco_venda,0.25) q1,percentile(preco_venda,0.5) mediana,percentile(preco_venda,0.75) q3 FROM p WHERE produto='GASOLINA' GROUP BY ano,estado_sigla,unidade_de_medida)
          SELECT q.ano,q.estado_sigla,q.unidade_de_medida,q.observacoes,q.q1,q.mediana,q.q3,
          min(CASE WHEN p.preco_venda>=q1-1.5*(q3-q1) THEN p.preco_venda END) limite_inferior,
          max(CASE WHEN p.preco_venda<=q3+1.5*(q3-q1) THEN p.preco_venda END) limite_superior
          FROM q JOIN p USING(ano,estado_sigla,unidade_de_medida) WHERE p.produto='GASOLINA'
          GROUP BY q.ano,q.estado_sigla,q.unidade_de_medida,q.observacoes,q.q1,q.mediana,q.q3'''}
    schemas={}; contagens={}
    for nome,sql in consultas.items():
        print('Agregando histórico completo:',nome,flush=True)
        d=s.sql(sql); d.write.option('compression','zstd').parquet(dest+'/'+nome)
        schemas[nome]=json.loads(d.schema.json()); contagens[nome]=s.read.parquet(dest+'/'+nome).count()
        subprocess.run(['hdfs','dfs','-get',dest+'/'+nome,str(local/nome)],check=True,timeout=600)
        salvar(local/'schemas.json',schemas)
    salvar(local/'manifesto.json',dict(status='concluido',catalogo=a.catalogo,hdfs=dest,contagens=contagens,inicio=2004,fim=2025,linhas_gold=bruto.count(),politica='Gold completa; grupos a partir de uma observação; 2014/1 excluído na Silver'))
finally:
    s.stop()
