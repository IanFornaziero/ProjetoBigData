"""Gera o notebook autocontido a partir do script e do dicionário versionados."""
import json
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]


def celula(tipo, texto):
    resultado = {"cell_type": tipo, "metadata": {}, "source": texto.splitlines(keepends=True)}
    if tipo == "code":
        resultado.update(execution_count=None, outputs=[])
    return resultado


def gerar():
    script = (RAIZ / "src/coleta.py").read_text(encoding="utf-8")
    dicionario = (RAIZ / "reports/dicionario_dados.md").read_text(encoding="utf-8")
    cells = [
        celula("markdown", """# ANP — coleta para a camada bronze

Execute as células em ordem no **Google Colab**. Este notebook contém o coletor e o
dicionário; não precisa acessar arquivos do seu computador.

**Recorte padrão:** Brasil, 2021–2025, apenas combustíveis automotivos.
São cinco anos completos, fixados para reprodução. A coleta usa apenas arquivos
semestrais para evitar sobreposição com os mensais.

Os nomes e valores dos campos originais ficam preservados como texto: sem limpar,
deduplicar, imputar nem converter preços/datas. Os CSVs/ZIPs originais também são
guardados. Registros de largura irregular recebem anotação técnica e permanecem
no Parquet; erros de sintaxe que impeçam a leitura geram falha explícita.

O Google Drive é usado por padrão para persistência. A execução usa lotes para
limitar memória, mas precisa de espaço para originais, CSVs extraídos e Parquet.
O benchmark faz três leituras completas de cada formato; pode ser desligado.

Fonte: [série histórica oficial da ANP](https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/serie-historica-de-precos-de-combustiveis).
"""),
        celula("code", "%pip -q install 'requests>=2.32,<3' 'beautifulsoup4>=4.12,<5' 'pyarrow>=17,<27' 'pandas>=2.2,<4'\n"),
        celula("markdown", "## 1. Destino e recorte\n\nAltere os parâmetros aqui. O recorte precisa ter os dois semestres de combustíveis automotivos disponíveis para cada ano. Para um teste menor, escolha um único ano. São esperados dez recursos semestrais no recorte de 2021–2025.\n"),
        celula("code", """from pathlib import Path

USAR_DRIVE = True
ANO_INICIO = 2021
ANO_FIM = 2025
GRUPOS = ("ca",)
TAMANHO_LOTE = 50_000
MEDIR_LEITURA = True

if USAR_DRIVE:
    from google.colab import drive
    drive.mount("/content/drive")
    RAIZ = Path("/content/drive/MyDrive/Projeto_BigData")
else:
    RAIZ = Path("/content/Projeto_BigData")

for pasta in ("src", "reports", "data/bronze", "data/silver", "data/gold"):
    (RAIZ / pasta).mkdir(parents=True, exist_ok=True)
print("Destino:", RAIZ)
"""),
        celula("markdown", "## 2. Código do coletor\n\nA célula abaixo grava o script no ambiente temporário do Colab. A seguinte salva uma cópia no projeto do Drive e importa essa versão.\n"),
        celula("code", "%%writefile /content/coleta_anp.py\n" + script),
        celula("code", """import importlib.util
import shutil
import sys

shutil.copy2("/content/coleta_anp.py", RAIZ / "src/coleta.py")
spec = importlib.util.spec_from_file_location("coleta_anp", "/content/coleta_anp.py")
coleta = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = coleta
spec.loader.exec_module(coleta)
"""),
        celula("markdown", "## 3. Dicionário\n\nA célula seguinte salva o dicionário junto dos resultados. Os tipos esperados são documentação; as colunas originais são strings na bronze.\n"),
        celula("code", "DICIONARIO = " + repr(dicionario) + "\n(RAIZ / 'reports/dicionario_dados.md').write_text(DICIONARIO, encoding='utf-8')\nfrom IPython.display import Markdown, display\ndisplay(Markdown(DICIONARIO))\n"),
        celula("markdown", """## 4. Coleta

Pode reexecutar após interrupções: arquivos baixados e Parquets concluídos são
verificados por SHA-256 e reutilizados. Essa retomada usa o snapshot local, sem
consultar revisões remotas na mesma URL. Para uma coleta nova, escolha outra pasta
`RAIZ`, preservando a anterior.

O processo registra falhas, continua nos demais recursos e gera erro ao final se
algo ficou incompleto. Nesse caso, corrija a causa indicada no log e reexecute.
Não prossiga para a leitura como se a coleta estivesse completa.
"""),
        celula("code", """import importlib.metadata
import json
import logging
import platform
from datetime import datetime, timezone

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", force=True)
ambiente = {
    "python": sys.version,
    "plataforma": platform.platform(),
    "pacotes": {p: importlib.metadata.version(p) for p in
                ("requests", "beautifulsoup4", "pyarrow", "pandas")},
    "parametros": {"ano_inicio": ANO_INICIO, "ano_fim": ANO_FIM,
                   "grupos": GRUPOS, "tamanho_lote": TAMANHO_LOTE,
                   "medir_leitura": MEDIR_LEITURA},
}
instante = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
coleta.salvar_json(RAIZ / "reports" / f"ambiente_{instante}.json", ambiente)
# Evita usar um resultado anterior se uma nova tentativa falhar.
resultado = None
resultado = coleta.executar(
    raiz=RAIZ, ano_inicio=ANO_INICIO, ano_fim=ANO_FIM, grupos=GRUPOS,
    tamanho_lote=TAMANHO_LOTE, medir_leitura=MEDIR_LEITURA,
)
PASTA_METADADOS = Path(resultado["pasta_metadados"])
coleta.salvar_json(PASTA_METADADOS / "ambiente.json", ambiente)
print(json.dumps(resultado, ensure_ascii=False, indent=2))
"""),
        celula("markdown", "## 5. Metadados, volume e comparação\n\nO mínimo de cinco milhões de linhas vem do PDF do projeto e é conferido com a contagem real, incluindo duplicados e registros irregulares. O número de anos sozinho não garante esse mínimo. Os tempos comparam parsing CSV e decodificação Arrow em lotes; cache, ordem fixa e armazenamento influenciam os resultados.\n"),
        celula("code", """import pandas as pd
from statistics import median

assert resultado is not None, "Execute a coleta até a conclusão antes de ler resultados."
manifesto = json.loads((PASTA_METADADOS / "manifesto.json").read_text(encoding="utf-8"))
assert all(r["status"] == "concluido" for r in manifesto), "A coleta tem falhas."
display(pd.read_csv(PASTA_METADADOS / "metadados.csv", keep_default_na=False))
print(f'Registros: {resultado["linhas"]:,}')
print(f'CSV: {resultado["csv_bytes"] / 1024**2:,.2f} MiB')
print(f'Parquet: {resultado["parquet_bytes"] / 1024**2:,.2f} MiB')
print(f'Redução: {resultado["reducao_percentual_csv_parquet"]:.2f}%')
if not resultado["minimo_5_milhoes_atingido"]:
    print("O recorte não atingiu 5 milhões de registros. Revise o recorte com o professor.")

itens = [c for recurso in manifesto for c in recurso["csvs"]]
comparacao = [
    {"grupo": c["grupo"], "ano": c["ano"], "semestre": c["semestre"],
     "arquivo": c["membro_zip_ou_csv"],
     "csv_mediana_s": median(c["benchmark"]["csv_segundos"]),
     "parquet_mediana_s": median(c["benchmark"]["parquet_segundos"])}
    for c in itens if "benchmark" in c
]
if comparacao:
    display(pd.DataFrame(comparacao))
else:
    print("Benchmark desativado nesta execução.")
print("Metadados salvos em:", PASTA_METADADOS)
"""),
        celula("markdown", """## 6. Leitura do Parquet sem carregar toda a série

A lista vem do manifesto concluído. A união de esquemas só permite consultar
arquivos que tenham colunas diferentes; não altera os Parquets gravados.
O exemplo lê apenas o primeiro lote. Não use `to_pandas()` sobre toda a série
se a memória disponível for pequena. As partições de ano/semestre correspondem
ao período informado no catálogo, sem converter ou filtrar datas dos registros.
"""),
        celula("code", """import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

arquivos = [c["parquet_local"] for c in itens]
schema = pa.unify_schemas([pq.read_schema(p) for p in arquivos])
base = ds.dataset(arquivos, format="parquet", schema=schema)
print("Registros no Parquet:", base.count_rows())
primeiro_lote = next(iter(base.to_batches(batch_size=5)), None)
if primeiro_lote is not None:
    display(primeiro_lote.to_pandas())
# Os preços e datas continuam strings; não há limpeza neste notebook.
"""),
        celula("markdown", """## Escopo e próximas etapas

Esta entrega cobre a coleta, o dicionário e os registros de volume, proveniência
e comparação de formatos. As pastas silver e gold estão reservadas.

O PDF também prevê EDA, integração com uma segunda fonte (por exemplo, municípios
do IBGE), limpeza e visualizações. Essas atividades não são executadas aqui.

O rodapé da página ANP declara [CC BY-ND 3.0](https://creativecommons.org/licenses/by-nd/3.0/deed.pt_BR)
para o site; não foi identificada uma licença separada para o dataset na página
ou no PDF de metadados consultados. O coletor registra essa declaração em
`fonte.json` e guarda o HTML consultado.

Os dados grandes ficam no Drive. Evite incluí-los no Git. Para repetir o snapshot,
conserve originais, hashes e metadados: a ANP pode revisar arquivos nas mesmas URLs.
"""),
    ]
    # IDs determinísticos evitam diffs sem alteração funcional.
    for i, cell in enumerate(cells):
        cell["id"] = f"anp-{i:02d}"
    notebook = {
        "cells": cells,
        "metadata": {
            "colab": {"name": "01_coleta_anp_colab.ipynb", "provenance": []},
            "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
            "language_info": {"name": "python", "version": "3.11"},
        },
        "nbformat": 4, "nbformat_minor": 5,
    }
    destino = RAIZ / "notebooks/01_coleta_anp_colab.ipynb"
    destino.parent.mkdir(parents=True, exist_ok=True)
    destino.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    gerar()
