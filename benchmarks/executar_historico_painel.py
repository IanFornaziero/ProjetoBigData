import sys,json
from pathlib import Path
from datetime import datetime,timezone
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from benchmarks.executar_silver import ROOT,COMPOSE,executar
r=next(json.loads(p.read_text(encoding='utf-8')) for p in sorted((ROOT/'reports/parte2/gold').glob('*/resumo.json'),reverse=True) if json.loads(p.read_text(encoding='utf-8')).get('status')=='concluido')
stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ'); rel=ROOT/'reports/parte2/historico_painel'/stamp; local=ROOT/'data/servico_historico'/stamp
cmd=COMPOSE+['exec','-T','client','timeout','--signal=TERM','--kill-after=20s','14400','spark-submit','spark/painel_historico.py','--catalogo',r['catalogo'],'--saida','/workspace/'+local.relative_to(ROOT).as_posix(),'--relatorios','/workspace/'+rel.relative_to(ROOT).as_posix()]
d=executar(cmd,rel,limite=14400,experimento='painel_historico_gold_completa',formato='parquet')
print('Status:',d['status'],'| pacote:',local); sys.exit(0 if d['status']=='concluido' else 1)
