"""Medições sem cache, um aquecimento + cinco válidas; mesma consulta e recorte."""
import csv,json,sys,time,statistics
from pathlib import Path
from datetime import datetime,timezone
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from dotenv import dotenv_values
from app.dados import consulta_pg,consulta_mongo
from servico.comum import validar
import psycopg
from pymongo import MongoClient
import psutil
ROOT=Path(__file__).resolve().parents[1]; e=dotenv_values(ROOT/'.env')
stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
rel=ROOT/'reports/parte2/benchmark_painel'/stamp; rel.mkdir(parents=True)
rows=[]; processo=psutil.Process(); t0=time.perf_counter()
try:
    with psycopg.connect(e['SUPABASE_READONLY_DB_URL'],autocommit=True) as pg, MongoClient(e['MONGODB_READONLY_URI'],serverSelectionTimeoutMS=15000) as c:
        db=c[e.get('MONGODB_PANEL_DATABASE','dw_anp_20261203t135337662088z')]
        for inicio in (2025,2018):
            f=dict(inicio=inicio,fim=2025,ufs=('SP','RJ'),produtos=('GASOLINA','ETANOL'),unidade='R$ / litro',foco='SP',ano=2025)
            total=sum(x['total'] for x in consulta_pg(pg,'qualidade',f))
            for tipo in ('anual','qualidade'):
                for rep in range(6):
                    resultados={}
                    for fonte in (('supabase','mongodb_atlas') if rep%2==0 else ('mongodb_atlas','supabase')):
                        t=time.perf_counter(); cpu=processo.cpu_times(); ram=processo.memory_info().rss
                        try:
                            data=consulta_pg(pg,tipo,f) if fonte=='supabase' else consulta_mongo(db,tipo,f)
                            resultados[fonte]=data; status='concluido'; erro=None
                        except Exception as ex: data=[]; status='falha'; erro=type(ex).__name__
                        tempo=time.perf_counter()-t; depois=processo.cpu_times()
                        row=dict(consulta=tipo,inicio=inicio,fim=2025,tecnologia=fonte,repeticao=rep,aquecimento=rep==0,
                                 linhas_entrada=total,linhas_resultado=len(data),tempo_s=tempo,status=status,classe_erro=erro,
                                 cpu_media_pct=100*(depois.user+depois.system-cpu.user-cpu.system)/max(tempo,1e-9),
                                 ram_max_bytes=max(ram,processo.memory_info().rss))
                        rows.append(row)
                        (rel/'resultados.json').write_text(json.dumps(rows,indent=2),encoding='utf-8')
                    if len(resultados)==2: validar(resultados['supabase'],resultados['mongodb_atlas'])
    status='concluido'
except BaseException as ex: status='falha'; (rel/'erro.json').write_text(json.dumps({'classe':type(ex).__name__}),encoding='utf-8')
finally:
    alvo=ROOT/'benchmarks/resultados.csv'
    with alvo.open(encoding='utf-8',newline='') as f: campos=next(csv.reader(f))
    with alvo.open('a',encoding='utf-8',newline='') as f:
        w=csv.DictWriter(f,fieldnames=campos)
        for i,r in enumerate(rows):
            out=dict(execucao=stamp+'_'+str(i),experimento='painel_'+r['consulta'],tecnologia=r['tecnologia'],formato='consulta_readonly',
                fracao_dados=r['linhas_entrada']/70488,executores=1,repeticao=r['repeticao'],tempo_s=r['tempo_s'],status=r['status'],
                cpu_media_pct=r['cpu_media_pct'],ram_max_bytes=r['ram_max_bytes'],relatorio=str(rel))
            w.writerow({k:out.get(k) for k in campos})
    grupos={}
    for r in rows:
        if not r['aquecimento'] and r['status']=='concluido': grupos.setdefault((r['consulta'],r['tecnologia'],r['linhas_entrada']),[]).append(r['tempo_s'])
    resumo=[dict(consulta=k[0],tecnologia=k[1],linhas=k[2],repeticoes=len(v),mediana_s=statistics.median(v),desvio_padrao_s=statistics.stdev(v) if len(v)>1 else None) for k,v in grupos.items()]
    (rel/'resumo.json').write_text(json.dumps(dict(status=status,segundos=time.perf_counter()-t0,grupos=resumo,
        metodo='Cliente sem cache Streamlit; ordem alternada; cache do servidor/SO não limpo; RAM início/fim; latência de rede incluída'),indent=2),encoding='utf-8')
print('Benchmark:',status,'|',rel)
if status!='concluido': sys.exit(1)
