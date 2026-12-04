"""Registra versões/configuração reais sem ler credenciais de serviços futuros."""
import json
import os
import subprocess
from datetime import datetime,timezone
from pathlib import Path

saida=Path('/workspace/reports/parte2/ambiente')/datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
saida.mkdir(parents=True,exist_ok=True)
comandos={'hadoop':['hadoop','version'],'spark':['spark-submit','--version'],
          'java':['java','-version'],'datanodes':['hdfs','dfsadmin','-report'],
          'yarn_nodes':['yarn','node','-list','-all'],
          'replicacao':['hdfs','getconf','-confKey','dfs.replication'],
          'tamanho_bloco':['hdfs','getconf','-confKey','dfs.blocksize']}
dados={'consulta_utc':datetime.now(timezone.utc).isoformat(),'comandos':{},
       'topologia_declarada':{'namenodes':1,'resourcemanagers':1,'workers':2,
          'datanodes_por_worker':1,'nodemanagers_por_worker':1,
          'memoria_yarn_por_worker_mb':int(os.environ.get('YARN_MEMORY_MB','2048')),
          'vcores_yarn_por_worker':int(os.environ.get('YARN_VCORES','2')),
          'replicacao_hdfs':2,'observacao':'Contêineres lógicos na mesma máquina Docker; não são servidores físicos independentes.'}}
for nome,args in comandos.items():
    r=subprocess.run(args,capture_output=True,text=True,timeout=120)
    texto=r.stdout+'\n'+r.stderr
    (saida/(nome+'.txt')).write_text(texto,encoding='utf-8')
    dados['comandos'][nome]={'codigo':r.returncode,'arquivo':nome+'.txt'}
(saida/'ambiente.json').write_text(json.dumps(dados,ensure_ascii=False,indent=2),encoding='utf-8')
if any(v['codigo'] for v in dados['comandos'].values()):
    raise RuntimeError('Falha na auditoria: '+str(saida))
print(saida)
