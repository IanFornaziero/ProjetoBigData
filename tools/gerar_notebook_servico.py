"""Controle local da publicação nos bancos remotos."""
import json,uuid
from pathlib import Path
from gerar_notebook import celula
root=Path(__file__).resolve().parents[1]
cells=[celula('markdown','''# Parte 2 — etapa 4: bancos de serviço

Kernel local com Docker para exportar; os bancos são remotos. Credenciais no .env
ignorado, nunca neste notebook. Leia servico/README.md e o documento 4.3.
Instale antes: python -m pip install -r servico/requirements.txt.
'''),celula('code',r'''from pathlib import Path
import subprocess,sys,json
RAIZ=Path(r"C:\Users\Ian\Documents\pyCodes\Etapa1")
subprocess.run([sys.executable,"servico/publicar.py","--verificar"],cwd=RAIZ,check=True)
'''),celula('markdown','''## Exportar o mesmo recorte para os dois bancos

O módulo 100 seleciona aproximadamente 1% de 2018–2025; dimensões ficam completas.
Agregações/referências são recalculadas no recorte. Execute somente um job por vez.
'''),celula('code','''subprocess.run([sys.executable,"benchmarks/executar_servico.py","--modulo","100"],cwd=RAIZ,check=True)
'''),celula('markdown','''## Publicar

Schema dw ocupado não é sobrescrito. Se a carga já foi concluída, apenas confira
os relatórios. --somente mongo permite retomar somente esse destino após sucesso
PostgreSQL. O Mongo usa outro banco por tentativa para preservar o anterior.
'''),celula('code','''PACOTE=max((RAIZ/"data/servico").iterdir(),key=lambda p:p.name)
assert json.loads((PACOTE/"manifesto.json").read_text(encoding="utf-8"))["status"]=="concluido"
subprocess.run([sys.executable,"servico/publicar.py","--pacote",str(PACOTE)],cwd=RAIZ,check=True)
'''),celula('markdown','''## Comparação e leitores do painel

Abra docs/comparacao_modelos_etapa4.md e os relatórios reais. PostgreSQL tem login
anp_painel, guardado no .env e validado para SELECT sem INSERT. No Atlas crie
usuário read no banco exato indicado em resumo.mongo.banco; coloque a URI em
MONGODB_READONLY_URI e execute servico/verificar_leitor_mongo.py --banco NOME.
CPU/RAM da publicação são do cliente local, não dos servidores remotos.
'''),celula('code','''pasta=max((RAIZ/"reports/parte2/servico").iterdir(),key=lambda p:p.name)
print(json.dumps(json.loads((pasta/"resumo.json").read_text(encoding="utf-8")),ensure_ascii=False,indent=2))
''')]
for c in cells: c['id']=uuid.uuid4().hex[:8]
nb=dict(cells=cells,metadata={'kernelspec':{'display_name':'Python 3 (local)','language':'python','name':'python3'}},nbformat=4,nbformat_minor=5)
(root/'notebooks/Parte2_04_bancos_local.ipynb').write_text(json.dumps(nb,ensure_ascii=False,indent=1),encoding='utf-8')
