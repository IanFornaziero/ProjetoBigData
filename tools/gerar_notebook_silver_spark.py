"""Notebook local de controle do pipeline Silver e monitor Docker."""
import json
import uuid
from pathlib import Path
from gerar_notebook import celula

root=Path(__file__).resolve().parents[1]
cells=[celula('markdown','''# Parte 2 — etapa 2: Silver PySpark e desempenho

Execute com kernel Python **local no computador com Docker**, não no Colab.
Siga o README para subir o Compose e preparar a Bronze no HDFS.
Sem segunda fonte; exclui ca-2014-01. A meta de 50 milhões não foi atingida.
O notebook controla o monitor externo: CPU/RAM incluem os cinco contêineres.
'''),celula('code',r'''from pathlib import Path
import subprocess
import sys

RAIZ=Path(r"C:\Users\Ian\Documents\pyCodes\Etapa1")
MANIFESTO=RAIZ/"reports/parte2/hdfs/20261130T173713258391Z/manifesto_hdfs.json"
ANOS=[2025]  # Teste inicial; use [] para o recorte inteiro.
REPETICOES=1  # Teste inicial; use 5 para cinco válidas + um aquecimento por modo.
LIMITE=1800
PARTE1=None  # Opcional: "/datalake/referencia/parte1", com os Parquets de um snapshot.
assert (RAIZ/"docker-compose.leve.yml").is_file()
assert MANIFESTO.is_file()
'''),celula('markdown','''## Executar

Esta célula ocupa o kernel até terminar. Os relatórios são gravados no disco
durante o job em `reports/parte2/silver/ID`. Veja `execucao.log` e `amostras.jsonl`
no editor. Cada execução cria um snapshot novo e não soma testes à base.
Se interromper, confira aplicações YARN ativas antes de executar novamente.
'''),celula('code','''cmd=[sys.executable,str(RAIZ/"benchmarks/executar_silver.py"),
     "--manifesto",str(MANIFESTO),"--repeticoes",str(REPETICOES),"--limite",str(LIMITE)]
if ANOS: cmd += ["--anos",*[str(a) for a in ANOS]]
if PARTE1: cmd += ["--parte1",PARTE1]
processo=subprocess.Popen(cmd,cwd=RAIZ)
try:
    codigo=processo.wait()
except KeyboardInterrupt:
    print("Interrompido: confira relatórios e aplicações em http://localhost:8088")
    raise
print("Código de saída:",codigo)
'''),celula('markdown','''## Conferir os relatórios

`desempenho.json` é o resultado do monitor; `resumo.json` é o resultado do job.
Consuma apenas snapshots com status concluído e marcador `_ETAPA2_CONCLUIDA`.
Comparação com a Parte 1 fica pendente se PARTE1 não for informado.
Na análise de desempenho, máximos de CPU/RAM são amostrados; cache do SO não
é esvaziado e recursos de Windows/aplicativos externos não entram na soma Docker.
'''),celula('code','''import json
pasta=max((RAIZ/"reports/parte2/silver").iterdir(),key=lambda p:p.name)
for nome in ("desempenho.json","resumo.json","comparacao_schema.json"):
    p=pasta/nome
    print(nome)
    print(json.dumps(json.loads(p.read_text(encoding="utf-8")),ensure_ascii=False,indent=2)
          if p.exists() else "Não gerado: confira execucao.log e o status da execução.")
''')]
for cell in cells:
    cell['id']=uuid.uuid4().hex[:8]
nb={'cells':cells,'metadata':{'kernelspec':{'display_name':'Python 3 (local)','language':'python','name':'python3'}},'nbformat':4,'nbformat_minor':5}
(root/'notebooks/Parte2_02_silver_local.ipynb').write_text(json.dumps(nb,ensure_ascii=False,indent=1),encoding='utf-8')
