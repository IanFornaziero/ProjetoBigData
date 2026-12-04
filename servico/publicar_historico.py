"""Acrescenta resumos completos sem substituir a amostra, suas tabelas ou benchmarks."""
import argparse,json,sys,time,os
from pathlib import Path
from datetime import datetime,timezone
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from servico.publicar import conexoes
from servico.comum import linhas,bson_valor,salvar,registrar_resultado
from psycopg import sql

p=argparse.ArgumentParser(); p.add_argument('--pacote',type=Path,required=True); a=p.parse_args()
root=Path(__file__).resolve().parents[1]; meta=json.loads((a.pacote/'manifesto.json').read_text(encoding='utf-8'))
assert meta['status']=='concluido'
rel=root/'reports/parte2/publicacao_historico'/datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ'); rel.mkdir(parents=True)
r={'status':'iniciado','fase':'conexao','pacote':str(a.pacote),'manifesto':meta}; pg=mg=None; t=time.perf_counter()
try:
    import psutil,threading
    parar=threading.Event(); amostras=[]
    def monitor():
        pr=psutil.Process(); pr.cpu_percent()
        with (rel/'amostras.jsonl').open('w',encoding='utf-8',buffering=1) as f:
            while not parar.wait(1):
                x=dict(tempo_s=time.perf_counter()-t,cpu_pct=pr.cpu_percent(),ram_bytes=pr.memory_info().rss); amostras.append(x); f.write(json.dumps(x)+'\n')
    thread=threading.Thread(target=monitor,daemon=True); thread.start()
    pg,mg=conexoes(); schemas=json.loads((a.pacote/'schemas.json').read_text(encoding='utf-8'))
    banco=os.getenv('MONGODB_PANEL_DATABASE','dw_anp_20261203t135337662088z'); db=mg[banco]
    r['fase']='postgres'; salvar(rel/'resumo.json',r)
    for nome,s in schemas.items():
        assert nome.startswith('painel_') and nome.replace('_','').isalnum()
        cols=[f['name'] for f in s['fields']]
        colsql=[]
        for f in s['fields']:
            typ={'string':'text','integer':'integer','short':'smallint','long':'bigint','double':'double precision','date':'date'}.get(f['type'],f['type'].replace('decimal','numeric'))
            colsql.append(sql.SQL('{} '+typ).format(sql.Identifier(f['name'])))
        pg.execute(sql.SQL('CREATE TABLE dw.{} ({})').format(sql.Identifier(nome),sql.SQL(',').join(colsql)))
        with pg.cursor().copy(sql.SQL('COPY dw.{} ({}) FROM STDIN').format(sql.Identifier(nome),sql.SQL(',').join(map(sql.Identifier,cols)))) as cp:
            for row in linhas(a.pacote/nome): cp.write_row(tuple(row[c] for c in cols))
        pg.execute(sql.SQL('CREATE INDEX ON dw.{} (ano,estado_sigla,unidade_de_medida)').format(sql.Identifier(nome)))
        pg.execute(sql.SQL('ALTER TABLE dw.{} ENABLE ROW LEVEL SECURITY').format(sql.Identifier(nome)))
        pg.execute(sql.SQL('CREATE POLICY leitura_painel ON dw.{} FOR SELECT TO anp_leitura USING(true)').format(sql.Identifier(nome)))
        pg.execute(sql.SQL('GRANT SELECT ON dw.{} TO anp_leitura').format(sql.Identifier(nome)))
        n=pg.execute(sql.SQL('SELECT count(*) FROM dw.{}').format(sql.Identifier(nome))).fetchone()[0]
        assert n==meta['contagens'][nome]
        if pg.execute('SELECT pg_database_size(current_database())').fetchone()[0]>400_000_000:
            raise ValueError('Orçamento PostgreSQL excedido; transação será revertida')
    assert int(pg.execute('SELECT sum(total) FROM dw.painel_qualidade').fetchone()[0])==meta['linhas_gold']
    pg.commit(); r['postgres']='concluido'; r['fase']='mongo'; salvar(rel/'resumo.json',r)
    for nome in schemas:
        if nome in db.list_collection_names(): raise ValueError('Coleção histórica já existe; não sobrescrita')
        print('Publicando',nome,flush=True); lote=[]
        for row in linhas(a.pacote/nome):
            lote.append(bson_valor(row))
            if len(lote)>=500: db[nome].insert_many(lote); lote=[]
        if lote: db[nome].insert_many(lote)
        db[nome].create_index([('ano',1),('estado_sigla',1),('unidade_de_medida',1)])
        assert db[nome].count_documents({})==meta['contagens'][nome]
        stats=db.command('dbStats')
        if max(stats['dataSize'],stats['storageSize'])+stats['indexSize']>400_000_000: raise ValueError('Orçamento excedido')
    r.update(status='concluido',fase='validado',mongo='concluido')
except Exception as e:
    if pg: pg.rollback()
    r.update(status='falha',classe_erro=type(e).__name__)
finally:
    if pg: pg.close()
    if mg: mg.close()
    parar.set(); thread.join(timeout=3)
    r['segundos']=time.perf_counter()-t
    for c in ('cpu_pct','ram_bytes'):
        r[c+'_maximo']=max((x[c] for x in amostras),default=None)
        r[c+'_medio']=sum(x[c] for x in amostras)/len(amostras) if amostras else None
    salvar(rel/'resumo.json',r)
    registrar_resultado(root,rel,r,experimento='painel_publicacao_historico')
    print('Status:',r['status'],'Relatório:',rel)
if r['status']!='concluido': sys.exit(1)
