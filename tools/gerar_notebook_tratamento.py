import json
from pathlib import Path

from gerar_notebook import celula

RAIZ = Path(__file__).resolve().parents[1]


def gerar():
    cells = [
        celula("markdown", """# ANP — etapa 3: tratamento e silver

Padroniza nomes/tipos, trata ausências, marca inválidos, duplicados e outliers,
e salva Parquet particionado na silver usando apenas os dados coletados da ANP.
**CNPJ e CEP continuam strings.** A bronze ANP é preservada.

O recorte vem do manifesto completo da coleta, inclusive 2018–2025.
Este notebook contém os scripts necessários, sem depender dos arquivos locais.
"""),
        celula("code", "%pip -q install 'duckdb>=1.1,<2' 'pyarrow>=17,<27' 'pandas>=2.2,<4'\n"),
        celula("markdown", "## 1. Configuração\n\nConfira a raiz. O tratamento usa apenas os Parquets coletados da ANP. `MANIFESTO = None` usa a última coleta registrada, que precisa estar concluída.\n"),
        celula("code", '''from pathlib import Path
from google.colab import drive
drive.mount("/content/drive")

RAIZ = Path("/content/drive/MyDrive/Projeto_BigData")
MANIFESTO = None
MEMORIA = "2GB"
DATA_REFERENCIA = None  # Dia atual em America/Sao_Paulo.
'''),
    ]
    for nome in ("analise.py", "tratamento.py"):
        cells.append(celula("markdown", "## Script: " + nome + "\n\nExecute para disponibilizar o código no Colab.\n"))
        cells.append(celula("code", f"%%writefile /content/{nome}\n" + (RAIZ / "src" / nome).read_text(encoding="utf-8")))
    cells += [
        celula("markdown", "## 2. Executar o tratamento\n\nRegistros são mantidos com flags; valores inválidos ficam null nos campos tipados. Outliers são sinalizados, sem capar preços. Uma nova execução gera outra pasta de snapshot, sem sobrescrever a anterior. O processamento pode usar disco temporário local.\n"),
        celula("code", '''import importlib
import json
import logging
import shutil
import sys

(RAIZ / "src").mkdir(parents=True, exist_ok=True)
for nome in ("analise.py", "tratamento.py"):
    shutil.copy2(Path("/content") / nome, RAIZ / "src" / nome)
sys.path.insert(0, str(RAIZ))
importlib.invalidate_caches()
for modulo in ("src.analise", "src.tratamento"):
    if modulo in sys.modules:
        importlib.reload(sys.modules[modulo])
from src.tratamento import executar_tratamento
logging.basicConfig(level=logging.INFO, force=True)
resultado = None
resultado = executar_tratamento(
    raiz=RAIZ, manifesto=MANIFESTO,
    memoria=MEMORIA, data_referencia=DATA_REFERENCIA,
)
print(json.dumps(resultado, ensure_ascii=False, indent=2))
'''),
        celula("markdown", "## 3. Tipos e log de limpeza\n\nOs totais antes/depois devem ser iguais, pois esta política marca problemas em vez de excluir linhas. Contagens de regras se sobrepõem.\n"),
        celula("code", '''import pandas as pd
from IPython.display import display

assert resultado is not None and resultado["status"] == "concluido"
RELATORIOS = Path(resultado["relatorios"])
display(pd.read_csv(RELATORIOS / "tipos_silver.csv", keep_default_na=False))
display(pd.read_csv(RELATORIOS / "log_limpeza.csv", keep_default_na=False))
'''),
        celula("markdown", "## 4. Ler somente o snapshot concluído\n\nA amostra abaixo filtra inválidos e duplicados excedentes apenas para consulta. A silver mantém todos eles. Outliers não são excluídos automaticamente. Não junte pastas de snapshots diferentes.\n"),
        celula("code", '''import duckdb

con = duckdb.connect()
PADRAO = str(Path(resultado["saida"]) / "**/*.parquet")
display(con.execute("SELECT * FROM read_parquet(?, hive_partitioning=true) WHERE NOT registro_invalido AND NOT duplicado_excedente LIMIT 10", [PADRAO]).fetchdf())
print("CNPJ e CEP são strings no Parquet; tipos completos acima.")
con.close()
'''),
        celula("markdown", "## Decisões e justificativas\n"),
        celula("code", "METODOLOGIA = " + repr((RAIZ / "reports/metodologia_tratamento.md").read_text(encoding="utf-8")) + '\nfrom IPython.display import Markdown\n(RELATORIOS / "metodologia.md").write_text(METODOLOGIA, encoding="utf-8")\ndisplay(Markdown(METODOLOGIA))\n'),
    ]
    for i,c in enumerate(cells):
        c["id"] = f"silver-{i:02d}"
    nb = {"nbformat":4,"nbformat_minor":5,"cells":cells,"metadata":{
        "colab":{"name":"03_tratamento_anp_colab.ipynb","provenance":[]},
        "kernelspec":{"display_name":"Python 3","name":"python3","language":"python"},
        "language_info":{"name":"python"}}}
    (RAIZ / "notebooks/03_tratamento_anp_colab.ipynb").write_text(json.dumps(nb,ensure_ascii=False,indent=1)+'\n',encoding="utf-8")


if __name__ == '__main__':
    gerar()
