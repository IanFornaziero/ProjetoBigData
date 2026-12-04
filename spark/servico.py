"""Exporta um recorte comum, dimensões completas e referências Spark para a etapa 4."""
import argparse
import json
import subprocess
import sys
from pathlib import Path
sys.path.insert(0,'/workspace')
from spark.gold import consultas,salvar


def main():
    p=argparse.ArgumentParser()
    p.add_argument('--gold',required=True); p.add_argument('--saida',required=True)
    p.add_argument('--modulo',type=int,default=100); p.add_argument('--max-linhas',type=int,default=150000)
    p.add_argument('--inicio',type=int,default=2018); p.add_argument('--fim',type=int,default=2025)
    p.add_argument('--relatorios')
    a=p.parse_args(); local=Path(a.saida); local.mkdir(parents=True,exist_ok=True)
    if a.modulo<1 or a.inicio>a.fim: p.error('Recorte inválido')
    from pyspark.sql import SparkSession,functions as F
    eventos=Path(a.relatorios or str(local/'relatorios'))/'eventos'; eventos.mkdir(parents=True,exist_ok=True)
    spark=(SparkSession.builder.enableHiveSupport()
        .config('spark.sql.warehouse.dir','hdfs:///datalake/catalogo/warehouse')
        .config('spark.hadoop.javax.jdo.option.ConnectionURL','jdbc:derby:/workspace/warehouse/metastore_db;create=true')
        .config('spark.eventLog.enabled','true').config('spark.eventLog.compress','false')
        .config('spark.eventLog.dir',eventos.resolve().as_uri())
        .getOrCreate())
    try:
        fs=spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
        path=spark._jvm.org.apache.hadoop.fs.Path
        if not fs.exists(path(a.gold+'/_ETAPA3_CONCLUIDA')): raise ValueError('Gold não concluída')
        db='anp_servico_'+local.name.lower(); destino='/datalake/servico/anp/execucao='+local.name
        spark.sql(f'CREATE DATABASE {db} LOCATION "{destino}"')
        nomes=['dim_endereco','dim_localidade','dim_combustivel','dim_revenda','dim_bandeira','dim_tempo','fato_preco_combustivel']
        schemas={}; contagens={}
        for nome in nomes:
            df=spark.read.parquet(a.gold+'/'+nome)
            if nome=='fato_preco_combustivel':
                df=df.where(F.col('ano_origem').between(a.inicio,a.fim)&(F.pmod(F.xxhash64('id_preco'),F.lit(a.modulo))==0))
                n=df.count()
                if not 0<n<=a.max_linhas: raise ValueError('Recorte vazio ou maior que --max-linhas; ajuste --modulo')
            df.write.mode('errorifexists').option('path',destino+'/'+nome).saveAsTable(db+'.'+nome)
            schemas[nome]=json.loads(df.schema.json()); contagens[nome]=df.count()
        spark.sql(f'''CREATE VIEW {db}.vw_precos AS SELECT f.*,t.ano,t.mes,trunc(f.data_coleta,'MM') competencia,
            l.estado estado_sigla,l.municipio,l.regiao,c.nome_combustivel produto,c.unidade_medida unidade_de_medida,
            coalesce(b.nome_bandeira,'BANDEIRA NÃO INFORMADA') bandeira
            FROM {db}.fato_preco_combustivel f JOIN {db}.dim_tempo t ON f.fk_tempo=t.id_tempo
            JOIN {db}.dim_localidade l ON f.fk_local=l.id_local JOIN {db}.dim_combustivel c ON f.fk_combustivel=c.id_combustivel
            JOIN {db}.dim_bandeira b ON f.fk_bandeira=b.id_bandeira''')
        spark.sql(f'CREATE VIEW {db}.vw_validos AS SELECT * FROM {db}.vw_precos WHERE elegivel_preco')
        for nome,cols in [('agg_precos_uf_ano','ano,produto,unidade_de_medida,estado_sigla'),('agg_precos_mensais','competencia,produto,unidade_de_medida,estado_sigla'),('agg_precos_bandeira','ano,produto,unidade_de_medida,estado_sigla,bandeira')]:
            df=spark.sql(f'SELECT {cols},count(*) observacoes,avg(preco_venda) preco_medio,min(preco_venda) preco_minimo,max(preco_venda) preco_maximo FROM {db}.vw_validos GROUP BY {cols} HAVING count(*)>=30')
            df.write.option('path',destino+'/'+nome).saveAsTable(db+'.'+nome)
            schemas[nome]=json.loads(df.schema.json()); contagens[nome]=df.count(); nomes.append(nome) if nome not in nomes else None
        params=dict(db=db,inicio=a.inicio,fim=a.fim,anos=a.fim-a.inicio+1,destaque=a.fim,uf='SP',minimo=30)
        sqls=consultas(Path('/workspace/warehouse/consultas.sql').read_text(encoding='utf-8'),params)
        esperados={}; schemas_esperados={}
        for i,sql in sqls:
            q=spark.sql(sql)
            esperados[str(i)]=[r.asDict() for r in q.collect()]
            schemas_esperados[str(i)]=json.loads(q.schema.json())
        # Embutir dimensões no documento; o estabelecimento pode mudar de bandeira/local.
        docs=spark.sql(f'''SELECT f.*,struct(t.data,t.ano,t.mes,t.dia,t.semestre) tempo,
            struct(l.estado AS uf,l.municipio,l.regiao,e.logradouro,e.num_rua,e.bairro,e.complemento) local,
            struct(c.nome_combustivel AS produto,c.unidade_medida AS unidade) combustivel,
            struct(r.CNPJ_revenda AS cnpj,r.nome_revenda AS nome) revenda,b.nome_bandeira bandeira
            FROM {db}.fato_preco_combustivel f JOIN {db}.dim_tempo t ON f.fk_tempo=t.id_tempo
            JOIN {db}.dim_localidade l ON f.fk_local=l.id_local JOIN {db}.dim_endereco e ON l.fk_endr=e.id_endr
            JOIN {db}.dim_combustivel c ON f.fk_combustivel=c.id_combustivel JOIN {db}.dim_revenda r ON f.fk_revenda=r.id_revenda
            JOIN {db}.dim_bandeira b ON f.fk_bandeira=b.id_bandeira''')
        docs.write.parquet(destino+'/documentos'); nomes.append('documentos')
        for nome in nomes:
            subprocess.run(['hdfs','dfs','-get',destino+'/'+nome,str(local/nome)],check=True,timeout=600)
        salvar(local/'schemas.json',schemas); salvar(local/'esperados.json',esperados)
        salvar(local/'schemas_esperados.json',schemas_esperados)
        salvar(local/'manifesto.json',dict(status='concluido',gold=a.gold,catalogo_spark=db,hdfs=destino,
             modulo=a.modulo,inicio=a.inicio,fim=a.fim,contagens=contagens,
             politica='dimensões completas; fato por ano de origem e pmod(xxhash64(id_preco),modulo)=0; agregações recalculadas no recorte'))
    finally: spark.stop()


if __name__=='__main__': main()
