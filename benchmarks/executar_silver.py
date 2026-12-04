"""Executar no Windows/host: acompanha Docker inclusive quando o Spark falha."""
import argparse
import csv
import json
import re
import signal
import subprocess
import sys
import threading
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
COMPOSE=['docker','compose','-f','docker-compose.yml','-f','docker-compose.leve.yml']


def classificar_saida(codigo):
    if codigo==124:
        return {'status':'timeout','codigo_saida':codigo,
                'erro':'O comando timeout encerrou o job ao atingir o limite configurado. SparkContext parado não significa pipeline concluído.'}
    return {'status':'concluido' if codigo==0 else 'falha','codigo_saida':codigo}


def memoria_bytes(s):
    m=re.fullmatch(r'\s*([\d.]+)\s*([a-zA-Z]+)\s*',s)
    if not m:
        raise ValueError('Memória Docker desconhecida: '+s)
    unidades={'B':1,'kB':1000,'MB':1000**2,'GB':1000**3,'KiB':1024,'MiB':1024**2,'GiB':1024**3,'TiB':1024**4}
    return float(m[1])*unidades[m[2]]


def amostrar(ids):
    r=subprocess.run(['docker','stats','--no-stream','--format','{{json .}}',*ids],capture_output=True,text=True,timeout=15)
    if r.returncode:
        raise RuntimeError(r.stderr)
    dados=[json.loads(l) for l in r.stdout.splitlines() if l.strip()]
    if len(dados)!=len(ids):
        raise RuntimeError('Amostra incompleta: nem todos os contêineres responderam.')
    return [{'nome':d['Name'],'cpu_pct':float(d['CPUPerc'].rstrip('%')),
             'ram_bytes':memoria_bytes(d['MemUsage'].split('/')[0]),
             'limite_bytes':memoria_bytes(d['MemUsage'].split('/')[1])} for d in dados]


def resumir(amostras):
    # Média ponderada pelo intervalo observado (stats pode levar mais de 1s).
    if not amostras:
        return {'amostras':0,'cpu_media_pct':None,'cpu_max_pct':None,'ram_media_bytes':None,'ram_max_bytes':None}
    pesos=[max(0.001,b['tempo_s']-a['tempo_s']) for a,b in zip(amostras,amostras[1:])]
    pesos.append(pesos[-1] if pesos else 1)
    return {'amostras':len(amostras),
            **{f'{nome}_media_{unidade}':sum(a[chave]*p for a,p in zip(amostras,pesos))/sum(pesos)
               for nome,unidade,chave in [('cpu','pct','cpu_pct'),('ram','bytes','ram_bytes')]},
            'cpu_max_pct':max(a['cpu_pct'] for a in amostras),
            'ram_max_bytes':max(a['ram_bytes'] for a in amostras)}


def eventos_spark(pasta):
    if not pasta.exists() or not any(p.is_file() and not p.name.startswith('.') for p in pasta.rglob('*')):
        return {'eventos_disponiveis':False,'tarefas_tentativas':None,'estagios_com_tarefas':None,'shuffle_read_bytes':None,'shuffle_write_bytes':None,'executor_run_time_ms':None}
    tarefas=shuffle_read=shuffle_write=duracao=0; stages=set()
    for p in pasta.rglob('*'):
        if not p.is_file() or p.name.startswith('.'):
            continue
        with p.open(encoding='utf-8') as f:
            for linha in f:
                try:
                    e=json.loads(linha)
                except json.JSONDecodeError:
                    continue # Última linha pode estar incompleta após queda.
                if e.get('Event')!='SparkListenerTaskEnd':
                    continue
                tarefas+=1; stages.add(e['Stage ID']); m=e.get('Task Metrics') or {}
                shuffle_read+=m.get('Shuffle Read Metrics',{}).get('Remote Bytes Read',0)+m.get('Shuffle Read Metrics',{}).get('Local Bytes Read',0)
                shuffle_write+=m.get('Shuffle Write Metrics',{}).get('Shuffle Bytes Written',0)
                duracao+=m.get('Executor Run Time',0)
    return {'eventos_disponiveis':True,'tarefas_tentativas':tarefas,'estagios_com_tarefas':len(stages),'shuffle_read_bytes':shuffle_read,'shuffle_write_bytes':shuffle_write,'executor_run_time_ms':duracao}


def executar(comando,pasta,intervalo=2,limite=1800,experimento='etapa2_silver',formato='csv_para_parquet'):
    pasta=Path(pasta); pasta.mkdir(parents=True,exist_ok=True)
    inicio=time.perf_counter(); amostras=[]; erros=[]; parar=threading.Event(); proc=None
    resumo={'status':'iniciado','comando':comando,'inicio_utc':datetime.now(timezone.utc).isoformat(),
            'metodo':'docker stats de todos os serviços Compose; RAM sem cache conforme CLI Linux; 100% CPU = um núcleo; média ponderada e máximo amostrado',
            'intervalo_s':intervalo,'limite_s':limite}
    def salvar():
        (pasta/'desempenho.json').write_text(json.dumps(resumo,ensure_ascii=False,indent=2),encoding='utf-8')
    salvar()
    def monitorar(ids):
        with (pasta/'amostras.jsonl').open('w',encoding='utf-8',buffering=1) as f:
            while not parar.is_set():
                try:
                    dados=amostrar(ids)
                    item={'tempo_s':time.perf_counter()-inicio,'cpu_pct':sum(d['cpu_pct'] for d in dados),'ram_bytes':sum(d['ram_bytes'] for d in dados),'containers':dados}
                    f.write(json.dumps(item)+'\n'); amostras.append(item)
                except Exception as exc:
                    erros.append({'tempo_s':time.perf_counter()-inicio,'erro':str(exc)})
                    f.write(json.dumps({'erro_monitor':erros[-1]})+'\n')
                parar.wait(intervalo)
    thread=None
    try:
        cfg=subprocess.run(COMPOSE+['config','--format','json'],cwd=ROOT,capture_output=True,text=True,timeout=30,check=True)
        (pasta/'compose.json').write_text(cfg.stdout,encoding='utf-8')
        ids=subprocess.check_output(COMPOSE+['ps','-q'],cwd=ROOT,text=True,timeout=30).split()
        if len(ids)!=5:
            raise RuntimeError('Esperados cinco serviços Docker em execução; suba o Compose primeiro.')
        # Falha de acesso às métricas é registrada antes de iniciar um job sem monitoramento.
        amostrar(ids)
        thread=threading.Thread(target=monitorar,args=(ids,),daemon=True); thread.start()
        with (pasta/'execucao.log').open('w',encoding='utf-8') as log:
            proc=subprocess.Popen(comando,cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
            codigo=proc.wait(timeout=limite+90)
        resumo.update(classificar_saida(codigo))
        for ident in ids:
            r=subprocess.run(['docker','inspect','--format','{{json .State}}',ident],capture_output=True,text=True,timeout=10)
            if r.returncode==0:
                resumo.setdefault('estado_containers',{})[ident]=json.loads(r.stdout)
    except KeyboardInterrupt:
        resumo.update(status='interrompido',erro='Interrupção pelo usuário; confira aplicações YARN ainda ativas.')
    except subprocess.TimeoutExpired:
        resumo.update(status='timeout',erro='Tempo limite excedido; confira aplicações YARN ainda ativas.')
    except Exception:
        resumo.update(status='falha',erro=traceback.format_exc())
    finally:
        if proc and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill(); proc.wait()
        parar.set()
        if thread:
            thread.join(timeout=20)
        resumo.update(segundos=time.perf_counter()-inicio,erros_monitor=erros,**resumir(amostras))
        resumo['cobertura_monitor']='com_lacunas' if erros else ('amostrada' if amostras else 'sem_amostras')
        try:
            resumo.update(eventos_spark(pasta/'eventos'))
        except Exception as exc:
            resumo['erro_eventos']=str(exc)
        salvar()
        with (pasta/'relatorio_desempenho.md').open('w',encoding='utf-8') as f:
            f.write('# Desempenho da execução\n\n```json\n'+json.dumps(resumo,ensure_ascii=False,indent=2)+'\n```\n')
        resultado=ROOT/'benchmarks/resultados.csv'
        campos=['execucao','experimento','tecnologia','formato','fracao_dados','executores','repeticao','tempo_s','status','cpu_media_pct','cpu_max_pct','ram_media_bytes','ram_max_bytes','tarefas_tentativas','shuffle_read_bytes','shuffle_write_bytes','relatorio']
        existe=resultado.exists() and resultado.stat().st_size>0
        if existe:
            with resultado.open(encoding='utf-8',newline='') as f:
                if next(csv.reader(f))!=campos:
                    raise ValueError('Cabeçalho resultados.csv incompatível; relatório individual preservado. Não sobrescrito.')
        with resultado.open('a',encoding='utf-8',newline='') as f:
            w=csv.DictWriter(f,fieldnames=campos)
            if not existe: w.writeheader()
            linha={c:resumo.get(c) for c in campos}
            linha.update(execucao=pasta.name,experimento=experimento,tecnologia='pyspark_yarn',formato=formato,tempo_s=resumo['segundos'],relatorio=str(pasta),fracao_dados='ver argumentos no resumo',repeticao=1,executores=1)
            w.writerow(linha)
    return resumo


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--manifesto',required=True,help='Caminho local do manifesto_hdfs.json')
    p.add_argument('--anos',type=int,nargs='+')
    p.add_argument('--repeticoes',type=int,default=5)
    p.add_argument('--limite',type=int,default=1800)
    p.add_argument('--parte1')
    a=p.parse_args()
    if a.limite<1 or a.repeticoes<1:
        p.error('Limite e repetições devem ser positivos.')
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    pasta=ROOT/'reports/parte2/silver'/stamp
    manifesto=Path(a.manifesto).resolve()
    # Caminho do host -> caminho do bind mount, sem interpolação em shell.
    caminho='/workspace/'+manifesto.relative_to(ROOT).as_posix()
    comando=COMPOSE+['exec','-T','client','timeout','--signal=TERM','--kill-after=20s',str(a.limite),
                    'spark-submit','spark/silver.py','--manifesto',caminho,
                    '--relatorios','/workspace/'+pasta.relative_to(ROOT).as_posix(),'--repeticoes',str(a.repeticoes)]
    if a.anos: comando+=['--anos',*[str(x) for x in a.anos]]
    if a.parte1: comando+=['--parte1',a.parte1]
    r=executar(comando,pasta,limite=a.limite)
    print('Status:',r['status'],'| Relatórios:',pasta,flush=True)
    if r['status']!='concluido': sys.exit(1)


if __name__=='__main__':
    main()
