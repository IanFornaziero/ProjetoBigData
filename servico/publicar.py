"""Carga em lotes do mesmo pacote nos dois bancos; sem credenciais em logs."""
import argparse
import csv
import json
import os
import sys
import threading
import time
from datetime import datetime,timezone
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from servico.comum import linhas,bson_valor,validar,salvar,referencias,registrar_resultado
from spark.gold import consultas
from mongodb.pipelines import pipeline
ROOT=Path(__file__).resolve().parents[1]


def conexoes():
    from dotenv import load_dotenv
    load_dotenv(ROOT/'.env',override=False)
    if not os.getenv('SUPABASE_DB_URL','').startswith(('postgresql://','postgres://')): raise ValueError('SUPABASE_DB_URL deve ser URI PostgreSQL')
    if not os.getenv('MONGODB_URI','').startswith(('mongodb://','mongodb+srv://')): raise ValueError('MONGODB_URI inválida')
    import psycopg
    from pymongo import MongoClient
    pg=psycopg.connect(os.environ['SUPABASE_DB_URL'],connect_timeout=15,sslmode='require',autocommit=False)
    try:
        mg=MongoClient(os.environ['MONGODB_URI'],serverSelectionTimeoutMS=15000,connectTimeoutMS=15000)
        mg.admin.command('ping')
    except BaseException:
        pg.close(); raise
    return pg,mg


def postgres_sql(m):
    import sqlglot
    import re
    params=dict(db='dw',inicio=m['inicio'],fim=m['fim'],anos=m['fim']-m['inicio']+1,destaque=m['fim'],uf='SP',minimo=30)
    saida=[]
    for i,sql in consultas((ROOT/'warehouse/consultas.sql').read_text(encoding='utf-8'),params):
        pgsql=sqlglot.transpile(sql,read='spark',write='postgres')[0]
        pgsql=re.sub(r'QUANTILE\(([^,()]+),\s*([0-9.]+)\)',r'PERCENTILE_CONT(\2) WITHIN GROUP (ORDER BY \1)',pgsql)
        pgsql=pgsql.replace('ADD_MONTHS(mes_anterior, 1)',"(mes_anterior + INTERVAL '1 month')::date")
        saida.append((i,pgsql))
    return saida


def carregar_pg(pg,pacote,schemas,rel,limite):
    from psycopg import sql
    from psycopg.rows import dict_row
    if pg.execute("SELECT count(*) FROM information_schema.tables WHERE table_schema='dw'").fetchone()[0]:
        raise ValueError('Schema dw já contém objetos; não sobrescrito. Use projeto dedicado ou revise a carga existente.')
    with pg.cursor() as cur:
        cur.execute((ROOT/'supabase/schema.sql').read_text(encoding='utf-8'))
        for nome,schema in schemas.items():
            print('PostgreSQL: carregando',nome,flush=True)
            cols=[c['name'] for c in schema['fields']]
            cmd=sql.SQL('COPY dw.{} ({}) FROM STDIN').format(sql.Identifier(nome),sql.SQL(',').join(sql.Identifier(c.lower()) for c in cols))
            with cur.copy(cmd) as copy:
                for row in linhas(pacote/nome): copy.write_row(tuple(row[c] for c in cols))
            if cur.execute('SELECT pg_database_size(current_database())').fetchone()[0]>limite:
                raise ValueError('Banco PostgreSQL ultrapassou orçamento de armazenamento; transação será revertida')
        cur.execute((ROOT/'supabase/views.sql').read_text(encoding='utf-8'))
        cur.execute((ROOT/'supabase/indices.sql').read_text(encoding='utf-8'))
        cur.execute('ANALYZE dw.fato_preco_combustivel')
    m=json.loads((pacote/'manifesto.json').read_text(encoding='utf-8'))
    esperados=referencias(pacote)
    resultados={}; planos={}
    for i,sql in postgres_sql(m):
        t=time.perf_counter()
        with pg.cursor(row_factory=dict_row) as cur: rows=cur.execute(sql).fetchall()
        validar(esperados[str(i)],rows)
        resultados[str(i)]={'linhas':len(rows),'segundos':time.perf_counter()-t}
        if i in (3,5,10): planos[str(i)]=pg.execute('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql).fetchone()[0]
    tamanho=pg.execute("SELECT pg_database_size(current_database()),sum(pg_total_relation_size(quote_ident(schemaname)||'.'||quote_ident(tablename))) FROM pg_tables WHERE schemaname='dw'").fetchone()
    salvar(rel/'postgres_consultas.json',resultados); salvar(rel/'postgres_explain.json',planos)
    pg.commit()
    return {'consultas':resultados,'database_bytes':tamanho[0],'dw_bytes':tamanho[1]}


def configurar_leitura_pg(pg):
    """Login dedicado; segredo gravado somente no .env ignorado."""
    import secrets
    import psycopg
    from psycopg import sql
    from psycopg.conninfo import conninfo_to_dict,make_conninfo
    from dotenv import set_key
    senha=os.getenv('SUPABASE_READER_PASSWORD') or secrets.token_urlsafe(30)
    existe=pg.execute("SELECT 1 FROM pg_roles WHERE rolname='anp_painel'").fetchone()
    if not existe:
        pg.execute(sql.SQL('CREATE ROLE anp_painel LOGIN PASSWORD {}').format(sql.Literal(senha)))
    elif not os.getenv('SUPABASE_READER_PASSWORD'):
        raise ValueError('Login anp_painel já existe; não alterar senha automaticamente. Informe SUPABASE_READER_PASSWORD local.')
    pg.execute('GRANT anp_leitura TO anp_painel'); pg.commit()
    dados=conninfo_to_dict(os.environ['SUPABASE_DB_URL']); usuario=dados['user']
    dados['user']='anp_painel'+('.'+usuario.split('.',1)[1] if '.' in usuario else '')
    dados['password']=senha
    dsn=make_conninfo(**dados)
    set_key(str(ROOT/'.env'),'SUPABASE_READER_PASSWORD',senha)
    set_key(str(ROOT/'.env'),'SUPABASE_READONLY_DB_URL',dsn)
    with psycopg.connect(dsn,sslmode='require',connect_timeout=15) as reader:
        count=reader.execute('SELECT count(*) FROM dw.fato_preco_combustivel').fetchone()[0]
        pode=reader.execute("SELECT has_table_privilege(current_user,'dw.fato_preco_combustivel','INSERT')").fetchone()[0]
        if pode: raise ValueError('Login do painel tem permissão de escrita inesperada')
    return {'login':'anp_painel','leitura_testada':True,'insert_permitido':False,'linhas_visiveis':count}


def carregar_mongo(mg,pacote,schemas,rel,limite):
    from pymongo import ASCENDING
    from bson import BSON
    from bson.decimal128 import Decimal128
    nome=os.getenv('MONGODB_DATABASE','dw_anp')+'_'+rel.name.lower()
    db=mg[nome]
    if db.list_collection_names(): raise ValueError('Banco Mongo de destino já existe; não sobrescrito')
    def inserir(colecao,rows):
        lote=[]; bytes_lote=0
        for row in rows:
            doc=bson_valor(row); tam=len(BSON.encode(doc))
            if lote and (len(lote)>=500 or bytes_lote+tam>4_000_000):
                db[colecao].insert_many(lote,ordered=True); lote=[]; bytes_lote=0
                s=db.command('dbStats'); ocupado=max(s['dataSize'],s['storageSize'])+s['indexSize']
                if ocupado>limite: raise ValueError('Mongo ultrapassou orçamento; banco parcial preservado para revisão')
            lote.append(doc); bytes_lote+=tam
        if lote: db[colecao].insert_many(lote,ordered=True)
    for tabela in schemas: inserir(tabela,linhas(pacote/tabela))
    def docs():
        for row in linhas(pacote/'documentos'):
            row['_id']=row['id_preco']; yield row
    inserir('fatos',docs())
    db.fatos.create_index([('tempo.ano',ASCENDING),('local.uf',ASCENDING),('combustivel.produto',ASCENDING)])
    db.fatos.create_index([('ano_origem',ASCENDING)])
    db.agg_precos_uf_ano.create_index([('ano',ASCENDING),('estado_sigla',ASCENDING),('produto',ASCENDING)])
    db.agg_precos_bandeira.create_index([('ano',ASCENDING),('estado_sigla',ASCENDING)])
    m=json.loads((pacote/'manifesto.json').read_text(encoding='utf-8')); esperado=referencias(pacote)
    saidas={}
    for i in (3,4,5,6,7,10):
        colecao,pipe=pipeline(i,m['inicio'],m['fim'],m['fim'])
        t=time.perf_counter(); rows=list(db[colecao].aggregate(pipe,maxTimeMS=120000))
        for r in rows: r.pop('_id',None)
        validar(esperado[str(i)],rows)
        saidas[str(i)]={'linhas':len(rows),'segundos':time.perf_counter()-t,'tipo':'pipeline_nativo'}
    for i in (1,2,8,9):
        # Estes quatro são resultados materializados Spark, explicitamente identificados.
        inserir('consulta_'+str(i).zfill(2),esperado[str(i)])
        rows=list(db['consulta_'+str(i).zfill(2)].find({},{'_id':0}))
        validar(esperado[str(i)],rows)
        saidas[str(i)]={'linhas':len(esperado[str(i)]),'tipo':'materializado_spark'}
    plano=db.command('explain',{'find':'fatos','filter':{'tempo.ano':m['fim'],'local.uf':'SP'}},verbosity='executionStats')
    salvar(rel/'mongo_explain.json',plano); salvar(rel/'mongo_consultas.json',saidas)
    tamanho=db.command('dbStats')
    if max(tamanho['dataSize'],tamanho['storageSize'])+tamanho['indexSize']>limite: raise ValueError('Mongo excedeu orçamento final incluindo índices')
    return {'banco':nome,'consultas':saidas,'data_bytes':tamanho['dataSize'],'storage_bytes':tamanho['storageSize'],'index_bytes':tamanho['indexSize']}


def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('--pacote',type=Path); p.add_argument('--verificar',action='store_true')
    p.add_argument('--somente',choices=('postgres','mongo','ambos'),default='ambos'); a=p.parse_args()
    rel=ROOT/'reports/parte2/servico'/datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ'); rel.mkdir(parents=True)
    r={'status':'iniciado','fase':'conexoes','acao':'verificar_conexoes' if a.verificar else 'publicar',
       'leituras_painel':'Mongo requer usuário readOnly criado no Atlas; PostgreSQL usa grupo anp_leitura NOLOGIN'}
    stop=threading.Event(); samples=[]
    def monitor():
        import psutil
        proc=psutil.Process(); proc.cpu_percent()
        with (rel/'amostras.jsonl').open('w',encoding='utf-8',buffering=1) as f:
            while not stop.wait(1):
                row={'tempo_s':time.perf_counter()-t,'cpu_pct':proc.cpu_percent(),'ram_bytes':proc.memory_info().rss}
                samples.append(row); f.write(json.dumps(row)+'\n')
    t=time.perf_counter(); thread=threading.Thread(target=monitor,daemon=True); thread.start(); pg=mg=None
    try:
        if not a.verificar:
            if not a.pacote: raise ValueError('--pacote obrigatório')
            for nome in ('manifesto.json','schemas.json','esperados.json','schemas_esperados.json'):
                if not (a.pacote/nome).is_file(): raise ValueError('Pacote incompleto: falta '+nome)
        pg,mg=conexoes(); t0=time.perf_counter(); pg.execute('SELECT 1').fetchone(); pg.rollback(); r['postgres_ping_s']=time.perf_counter()-t0
        t0=time.perf_counter(); mg.admin.command('ping'); r['mongo_ping_s']=time.perf_counter()-t0
        if not a.verificar:
            if not a.pacote: raise ValueError('--pacote obrigatório para publicar')
            pacote=a.pacote.resolve(); m=json.loads((pacote/'manifesto.json').read_text(encoding='utf-8'))
            if m['status']!='concluido': raise ValueError('Pacote incompleto')
            schemas=json.loads((pacote/'schemas.json').read_text(encoding='utf-8'))
            if a.somente in ('postgres','ambos'):
                r['fase']='postgres'; salvar(rel/'resumo.json',r); t0=time.perf_counter()
                r['postgres']=carregar_pg(pg,pacote,schemas,rel,400_000_000); r['postgres_carga_s']=time.perf_counter()-t0
                r['postgres_leitura']=configurar_leitura_pg(pg)
            if a.somente in ('mongo','ambos'):
                r['fase']='mongo'; salvar(rel/'resumo.json',r); t0=time.perf_counter()
                r['mongo']=carregar_mongo(mg,pacote,schemas,rel,400_000_000); r['mongo_carga_s']=time.perf_counter()-t0
            r['recorte']=m
        r['status']='concluido'
    except BaseException as exc:
        # Conexões podem aparecer nas mensagens das bibliotecas; nunca registrar str(exc).
        r.update(status='falha',classe_erro=type(exc).__name__,orientacao='Confira rede/IP Atlas, credenciais, permissão, orçamento, recorte e relatórios da fase. Valores de conexão não são registrados.')
        if isinstance(exc,ValueError):
            msg=str(exc)
            if '://' not in msg and 'password' not in msg.lower(): r['detalhe']=msg
        if pg: pg.rollback()
    finally:
        if pg: pg.close()
        if mg: mg.close()
        stop.set(); thread.join(timeout=3)
        r.update(segundos=time.perf_counter()-t,amostras=len(samples),metodo='CPU do processo cliente em % de um núcleo e RAM RSS; não mede servidores remotos')
        for chave in ('cpu_pct','ram_bytes'):
            r[chave+'_medio']=sum(x[chave] for x in samples)/len(samples) if samples else None
            r[chave+'_maximo']=max((x[chave] for x in samples),default=None)
        salvar(rel/'resumo.json',r)
        try: registrar_resultado(ROOT,rel,r)
        except Exception as e:
            r['aviso_csv']=type(e).__name__; salvar(rel/'resumo.json',r)
        (rel/'desempenho.md').write_text('```json\n'+json.dumps(r,ensure_ascii=False,indent=2,default=str)+'\n```',encoding='utf-8')
        print('Status:',r['status'],'| fase:',r['fase'],'| relatório:',rel)
    if r['status']!='concluido': sys.exit(1)


if __name__=='__main__': main()
