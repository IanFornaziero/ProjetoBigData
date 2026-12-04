"""Controlador local da Gold: mesmo monitor de CPU/RAM/falhas da Silver."""
import argparse
import json
import sys
from datetime import datetime,timezone
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from benchmarks.executar_silver import ROOT,COMPOSE,executar


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--silver',help='Snapshot HDFS concluído. Default: última Silver local de status concluido')
    p.add_argument('--ano-inicio',type=int,default=2018); p.add_argument('--ano-fim',type=int,default=2025)
    p.add_argument('--ano-destaque',type=int,default=2025); p.add_argument('--uf',default='SP')
    p.add_argument('--min-observacoes',type=int,default=30); p.add_argument('--limite',type=int,default=1800)
    a=p.parse_args()
    if a.limite<1: p.error('Limite deve ser positivo.')
    if not a.silver:
        resumos=sorted((ROOT/'reports/parte2/silver').glob('*/resumo.json'),reverse=True)
        validos=[json.loads(p.read_text(encoding='utf-8')) for p in resumos]
        validos=[r for r in validos if r.get('status')=='concluido']
        if not validos: p.error('Nenhuma Silver concluída; informe --silver ou conclua a etapa 2.')
        a.silver=validos[0]['saida']
    print('Snapshot Silver selecionado:',a.silver,flush=True)
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    rel=ROOT/'reports/parte2/gold'/stamp
    cmd=COMPOSE+['exec','-T','client','timeout','--signal=TERM','--kill-after=20s',str(a.limite),
                 'spark-submit','spark/gold.py','--silver',a.silver,'--relatorios','/workspace/'+rel.relative_to(ROOT).as_posix()]
    for nome in ('ano_inicio','ano_fim','ano_destaque','uf','min_observacoes'):
        cmd+=['--'+nome.replace('_','-'),str(getattr(a,nome))]
    r=executar(cmd,rel,limite=a.limite,experimento='etapa3_gold',formato='parquet')
    print('Status:',r['status'],'| Relatórios:',rel,flush=True)
    if r['status']!='concluido': sys.exit(1)


if __name__=='__main__': main()
