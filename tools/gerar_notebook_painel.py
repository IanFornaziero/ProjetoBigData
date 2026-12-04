import json,uuid
from pathlib import Path
from gerar_notebook import celula
root=Path(__file__).resolve().parents[1]
cells=[celula('markdown','''# Parte 2 — etapa 5: painel Streamlit

Use kernel Python local; o Docker pode ficar desligado. Os dados vêm de conexões
readOnly com Supabase e Atlas. Não coloque chaves neste notebook; preencha .env.
Leia app/README.md. O painel tem dez visualizações combinadas, cobertura das UFs
e seis gráficos de desempenho. O painel histórico cobre 2004–2025 por resumos da
Gold completa; a amostra anterior da etapa 4 é preservada para auditoria.
'''),celula('code',r'''from pathlib import Path
import subprocess,sys,json,time
RAIZ=Path(r"C:\Users\Ian\Documents\pyCodes\Etapa1")
# Instalação, se necessária no kernel local:
# subprocess.run([sys.executable,"-m","pip","install","-r","app/requirements.txt"],cwd=RAIZ,check=True)
'''),celula('markdown','''## Verificar ou iniciar o painel

Se a sessão registrada já está executando, confira o link e o health check.
O iniciador recusa porta ocupada. O túnel deixa o painel público enquanto o
computador e o processo continuarem ativos. Credenciais são lidas via st.secrets.
'''),celula('code','''pastas=sorted((RAIZ/"reports/parte2/painel").glob("*/resumo.json"))
if pastas:
    print(json.dumps(json.loads(pastas[-1].read_text(encoding="utf-8")),ensure_ascii=False,indent=2))
# Para iniciar quando não houver sessão ativa:
# processo=subprocess.Popen([sys.executable,"app/iniciar.py","--ngrok"],cwd=RAIZ,
#     creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0))
'''),celula('markdown','''## Medições controladas do painel

O benchmark lê duas consultas em dois tamanhos, cinco repetições válidas e um
aquecimento por caso. Ordem alternada, sem cache Streamlit. Não mede CPU remota
nem limpa cache dos servidores. Speedup de executores e Silver × Gold permanecem
experimentos adicionais, explicitados na página Desempenho.
'''),celula('code','''# Para repetir as medições readOnly:
# subprocess.run([sys.executable,"benchmarks/painel.py"],cwd=RAIZ,check=True)
p=max((RAIZ/"reports/parte2/benchmark_painel").glob("*/resumo.json"))
print(json.dumps(json.loads(p.read_text(encoding="utf-8")),ensure_ascii=False,indent=2))
'''),celula('markdown','''## Encerrar

Execute a célula abaixo quando quiser encerrar o painel e o túnel. Ela preserva
os relatórios e usa um sinalizador no diretório da sessão, sem apagar dados.
'''),celula('code','''# subprocess.run([sys.executable,"app/parar.py"],cwd=RAIZ,check=True)
''')]
for c in cells: c['id']=uuid.uuid4().hex[:8]
nb=dict(cells=cells,metadata={'kernelspec':{'display_name':'Python 3 (local)','language':'python','name':'python3'}},nbformat=4,nbformat_minor=5)
(root/'notebooks/Parte2_05_painel_local.ipynb').write_text(json.dumps(nb,ensure_ascii=False,indent=1),encoding='utf-8')
