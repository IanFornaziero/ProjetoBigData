"""Notebook local para a etapa 3, usando o monitor Docker existente."""
import json
import uuid
from pathlib import Path
from gerar_notebook import celula

root=Path(__file__).resolve().parents[1]
cells=[celula('markdown','''# Parte 2 — etapa 3: Gold dimensional

Kernel Python **local**, com Docker iniciado. Não execute no Colab.
O modelo segue o diagrama do autor, com preço de venda na fato, dim_revenda
mantida com CNPJ/nome e dim_tempo acrescentada. Leia o README e o dicionário.
Não execute junto com outro job Spark: o catálogo Derby tem um único escritor.
'''),celula('code',r'''from pathlib import Path
import subprocess
import sys
RAIZ=Path(r"C:\Users\Ian\Documents\pyCodes\Etapa1")
SILVER=None  # Última Silver concluída, ou caminho HDFS específico.
ANO_INICIO=2018
ANO_FIM=2025
ANO_DESTAQUE=2025
UF="SP"
LIMITE=1800
'''),celula('markdown','''## Executar Gold e consultas

Cada execução cria um catálogo e um snapshot próprios. Se sua Silver só tem 2025,
o painel nacional fixo 2018–2025 e a consulta de compra 2018–2020 não terão dados.
Isso fica registrado; não são geradas respostas fictícias. Para teste restrito de
2025, ajuste ANO_INICIO=2025. Para as dez respostas históricas, use a Silver completa.
Os relatórios de CPU/RAM, tarefas, shuffle e falhas ficam em reports/parte2/gold/ID.
'''),celula('code','''cmd=[sys.executable,str(RAIZ/"benchmarks/executar_gold.py"),
     "--ano-inicio",str(ANO_INICIO),"--ano-fim",str(ANO_FIM),
     "--ano-destaque",str(ANO_DESTAQUE),"--uf",UF,"--limite",str(LIMITE)]
if SILVER: cmd += ["--silver",SILVER]
proc=subprocess.Popen(cmd,cwd=RAIZ)
codigo=proc.wait()
print("Código de saída:",codigo)
'''),celula('markdown','''## Conferir resultado

Confira resumo e desempenho; consuma somente snapshots com _ETAPA3_CONCLUIDA.
Abra dicionario_gold.md, catalogo.sql, consultas_executadas.sql, respostas.json e
os dez CSVs no diretório da execução. Os CSVs são resultados agregados, não a fato.
O catálogo Hive persiste em warehouse/metastore_db; guarde esse diretório e os
volumes HDFS. Use o mesmo catálogo em sessões seguintes (instruções no README).
'''),celula('code','''import json
pasta=max((RAIZ/"reports/parte2/gold").iterdir(),key=lambda p:p.name)
for nome in ("resumo.json","desempenho.json","respostas.json"):
    p=pasta/nome
    print(nome)
    print(json.dumps(json.loads(p.read_text(encoding="utf-8")),ensure_ascii=False,indent=2)
          if p.exists() else "Não gerado; confira execucao.log.")
print("Dicionário:",pasta/"dicionario_gold.md")
''')]
for c in cells: c['id']=uuid.uuid4().hex[:8]
nb={'cells':cells,'metadata':{'kernelspec':{'display_name':'Python 3 (local)','language':'python','name':'python3'}},'nbformat':4,'nbformat_minor':5}
(root/'notebooks/Parte2_03_gold_local.ipynb').write_text(json.dumps(nb,ensure_ascii=False,indent=1),encoding='utf-8')
