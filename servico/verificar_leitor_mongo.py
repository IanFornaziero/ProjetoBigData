"""Teste de leitura usando a URI do painel, sem tentativa de escrita."""
import argparse,os,json,sys,time
from datetime import datetime,timezone
from pathlib import Path
from dotenv import load_dotenv
from pymongo import MongoClient
root=Path(__file__).resolve().parents[1]; load_dotenv(root/'.env')
p=argparse.ArgumentParser(); p.add_argument('--banco',required=True); a=p.parse_args()
uri=os.getenv('MONGODB_READONLY_URI')
rel=root/'reports/parte2/leitor_mongo'/datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
rel.mkdir(parents=True)
import psutil
proc=psutil.Process(); inicio=time.perf_counter(); cpu0=proc.cpu_times(); rss0=proc.memory_info().rss
r={'status':'iniciado','banco':a.banco,'metodo':'RAM amostrada no início/fim e CPU do processo cliente; não mede servidor remoto'}
try:
    if not uri: raise ValueError('MONGODB_READONLY_URI ausente')
    with MongoClient(uri,serverSelectionTimeoutMS=15000) as c:
        n=c[a.banco].fatos.count_documents({})
        roles=c[a.banco].command('connectionStatus',showPrivileges=True)['authInfo']
        actions={a for p in roles.get('authenticatedUserPrivileges',[]) for a in p.get('actions',[])}
        if actions&{'insert','update','remove','createCollection','dropCollection','dropDatabase'}:
            raise ValueError('Privilégio de escrita encontrado na conexão de leitura')
        r.update(status='concluido',fatos_visiveis=n,acoes_escrita=False)
except Exception as e:
    r.update(status='falha',classe_erro=type(e).__name__)
finally:
    r['segundos']=time.perf_counter()-inicio; cpu1=proc.cpu_times()
    r['cpu_medio_pct']=100*(cpu1.user+cpu1.system-cpu0.user-cpu0.system)/max(r['segundos'],1e-9)
    r['ram_maximo_amostrado_bytes']=max(rss0,proc.memory_info().rss)
    (rel/'resumo.json').write_text(json.dumps(r,ensure_ascii=False,indent=2),encoding='utf-8')
    print('Status:',r['status'],'| relatório:',rel)
if r['status']!='concluido': sys.exit(1)
