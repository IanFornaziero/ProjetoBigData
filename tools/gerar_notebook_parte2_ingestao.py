"""Gera coleta ampliada autocontida para Colab; infraestrutura descrita no README."""
import json
from pathlib import Path
from gerar_notebook import celula

RAIZ=Path(__file__).resolve().parents[1]


def gerar():
    cells=[celula('markdown', '''# Parte 2 — etapa 1: coleta histórica e ingestão Bronze

Esta etapa amplia os combustíveis automotivos para **2004–2025**, 44 semestres.
O total de 50 milhões será verificado com a contagem real; não é garantido apenas
por ampliar os anos. Não soma arquivos mensais aos semestrais e não cria réplicas
de registros para aumentar a contagem.

Este notebook faz a coleta no Colab. Para HDFS, YARN e Spark, escolha o Docker
local com memória reduzida ou o cluster gerenciado na nuvem. O README explica
como copiar os originais do Drive para o projeto local e executar a ingestão.
A opção em nuvem é controlada por Parte2_02_cluster_nuvem.ipynb.

A contagem registra aspas irregulares sem editar os originais. Contagens anteriores
válidas são reutilizadas; baixar novamente o arquivo não corrige sua sintaxe CSV.

Supabase/MongoDB serão usados em etapas futuras. Nenhum secret é lido aqui.
'''),celula('code',"%pip -q install 'requests>=2.32,<3' 'beautifulsoup4>=4.12,<5' 'pyarrow>=17,<27'\n"),
        celula('markdown','## 1. Configuração\n\nA raiz preserva a Parte 1. A execução cria relatórios próprios em `reports/parte2` e reutiliza downloads válidos. A coleta ampliada não altera os Parquets ou o ponteiro da Parte 1.\n'),
        celula('code','''from pathlib import Path
from google.colab import drive
drive.mount("/content/drive")
RAIZ=Path("/content/drive/MyDrive/Projeto_BigData")
ANO_INICIO=2004
ANO_FIM=2025
''')]
    for nome in ('coleta.py','ingestao_parte2.py'):
        cells.append(celula('code','%%writefile /content/'+nome+'\n'+(RAIZ/'src'/nome).read_text(encoding='utf-8')))
    cells += [celula('markdown','## 2. Coletar e contar registros reais\n\nO primeiro ano disponível nos semestrais é 2004. O fim padrão é 2025 para usar anos completos. O processo pode demorar, mas faz leitura sequencial sem carregar toda a base em memória. Contagens desta etapa ficam em cache e são reutilizadas pelo hash. Cabeçalhos e registros totalmente vazios não contam para a meta; os arquivos brutos não são alterados.\n'),
        celula('code','''import importlib
import json
import logging
import shutil
import sys

(RAIZ/"src").mkdir(parents=True,exist_ok=True)
for nome in ("coleta.py","ingestao_parte2.py"):
    shutil.copy2(Path("/content")/nome,RAIZ/"src"/nome)
sys.path.insert(0,str(RAIZ))
importlib.invalidate_caches()
for nome in ("src.coleta","src.ingestao_parte2"):
    if nome in sys.modules:
        importlib.reload(sys.modules[nome])
from src.ingestao_parte2 import coletar
logging.basicConfig(level=logging.INFO,force=True)
resultado=None
resultado=coletar(RAIZ,ANO_INICIO,ANO_FIM)
print(json.dumps(resultado,ensure_ascii=False,indent=2))
'''),celula('markdown','## 3. Verificar o requisito de volume\n\nO status da coleta é diferente do atendimento à meta. Se a contagem ficar abaixo de 50 milhões, o erro abaixo é intencional: os arquivos já coletados são preservados, mas a exigência permanece pendente. Não estenda para anos sem links nem conte cópias, linhas de cabeçalho, Parquets/CSVs equivalentes ou réplicas HDFS como novos registros.\n'),
        celula('code','''assert resultado is not None
print(f"Registros reais contados: {resultado['linhas']:,}")
print(f"Faltam para a meta: {resultado['linhas_faltantes']:,}")
assert resultado["meta_atingida"], (
    "O histórico automotivo coletado ainda não atende aos 50 milhões. "
    "Será necessário decidir uma fonte complementar real ou outro recorte com o professor. "
    "Os arquivos coletados continuam salvos; consulte resumo.json."
)
'''),celula('markdown','''## 4. Continuar no cluster gerenciado

Siga a seção Parte 2 do README para preparar a conta/projeto Google Cloud e abra
Parte2_02_cluster_nuvem.ipynb. O notebook envia os originais ao Cloud Storage antes
de criar VMs, submete a ingestão ao HDFS e persiste as evidências no bucket.
A criação exige uma ação explícita após conferir créditos e preços.

As saídas exigidas são: manifesto HDFS, `fsck.txt`, distribuição dos DataNodes,
tamanho, contagem de blocos, versões do ambiente e teste Spark/YARN. A verificação
de volume insuficiente não é resolvida pela existência de duas réplicas HDFS.
''')]
    for i,c in enumerate(cells):
        c['id']=f'parte2-ingestao-{i:02d}'
    nb={'nbformat':4,'nbformat_minor':5,'cells':cells,'metadata':{
        'colab':{'name':'Parte2_01_ambiente_ingestao.ipynb','provenance':[]},
        'kernelspec':{'display_name':'Python 3','name':'python3','language':'python'},'language_info':{'name':'python'}}}
    (RAIZ/'notebooks/Parte2_01_ambiente_ingestao.ipynb').write_text(json.dumps(nb,ensure_ascii=False,indent=1)+'\n',encoding='utf-8')


if __name__=='__main__':
    gerar()
