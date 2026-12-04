"""Prepara pacote no Spark; credenciais são usadas apenas pelo publicador do host."""
import argparse,json,sys
from pathlib import Path
from datetime import datetime,timezone
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from benchmarks.executar_silver import ROOT,COMPOSE,executar

p=argparse.ArgumentParser(); p.add_argument('--modulo',type=int,default=100); p.add_argument('--inicio',type=int,default=2018); p.add_argument('--fim',type=int,default=2025); p.add_argument('--limite',type=int,default=1800)
a=p.parse_args()
validos=[json.loads(p.read_text(encoding='utf-8')) for p in sorted((ROOT/'reports/parte2/gold').glob('*/resumo.json'),reverse=True)]
gold=next(r for r in validos if r.get('status')=='concluido')['saida']
stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
local=ROOT/'data/servico'/stamp; rel=ROOT/'reports/parte2/exportacao_servico'/stamp
cmd=COMPOSE+['exec','-T','client','timeout','--signal=TERM','--kill-after=20s',str(a.limite),'spark-submit','spark/servico.py','--gold',gold,'--saida','/workspace/'+local.relative_to(ROOT).as_posix(),'--modulo',str(a.modulo),'--inicio',str(a.inicio),'--fim',str(a.fim)]
cmd+=['--relatorios','/workspace/'+rel.relative_to(ROOT).as_posix()]
r=executar(cmd,rel,limite=a.limite,experimento='etapa4_exportacao_recorte',formato='parquet')
print('Status:',r['status'],'| pacote:',local)
sys.exit(0 if r['status']=='concluido' else 1)
