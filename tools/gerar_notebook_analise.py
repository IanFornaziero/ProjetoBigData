"""Gera notebook de análise autocontido a partir de src/analise.py."""
import json
from pathlib import Path

from gerar_notebook import celula

RAIZ = Path(__file__).resolve().parents[1]


def gerar():
    cells = [
        celula("markdown", """# ANP — diagnóstico de qualidade e rankings por estado

Execute após concluir a coleta. Lê a bronze e salva relatórios, sem alterar os dados
originais. Usa o recorte do manifesto, incluindo 2018–2025 caso essa seja sua coleta.
Não há coluna de idade nesta base: as verificações se aplicam a datas, preços e UFs.
"""),
        celula("code", "%pip -q install 'duckdb>=1.1,<2' 'pandas>=2.2,<4' 'pyarrow>=17,<27'\n"),
        celula("markdown", "## 1. Configuração\n\nUse a mesma pasta da coleta. `MANIFESTO = None` seleciona a última execução registrada; ela precisa estar concluída. Para outra execução, informe o caminho completo do manifesto. O banco temporário fica no disco local do Colab.\n"),
        celula("code", '''from pathlib import Path
from google.colab import drive
drive.mount("/content/drive")

RAIZ = Path("/content/drive/MyDrive/Projeto_BigData")
MANIFESTO = None
MEMORIA = "2GB"
MIN_OBSERVACOES = 30
DATA_REFERENCIA = None  # Usa o dia atual em America/Sao_Paulo.
LIMITE_PRECO_ALERTA = None  # Opcional; preço alto sozinho não prova erro.
'''),
        celula("markdown", "## 2. Script de análise\n\nA célula abaixo grava o script no ambiente Colab. A próxima salva uma cópia no projeto, importa o código e executa a análise.\n"),
        celula("code", "%%writefile /content/analise_anp.py\n" + (RAIZ / "src/analise.py").read_text(encoding="utf-8")),
        celula("code", '''import importlib.util
import json
import logging
import shutil
import sys

(RAIZ / "src").mkdir(parents=True, exist_ok=True)
shutil.copy2("/content/analise_anp.py", RAIZ / "src/analise.py")
spec = importlib.util.spec_from_file_location("analise_anp", "/content/analise_anp.py")
analise = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = analise
spec.loader.exec_module(analise)
logging.basicConfig(level=logging.INFO, force=True)
resultado = None
resultado = analise.executar_analise(
    raiz=RAIZ, manifesto=MANIFESTO, memoria=MEMORIA,
    min_observacoes=MIN_OBSERVACOES, data_referencia=DATA_REFERENCIA,
    limite_preco=LIMITE_PRECO_ALERTA,
)
print("Relatórios salvos em:", resultado["pasta"])
print("Registros analisados:", resultado["registros"])
'''),
        celula("markdown", """## 3. Percentuais de duplicados, nulos e inválidos por ano

O ano é o da origem do arquivo, inclusive quando a data do registro é inválida.
Duplicados excedentes contam cópias além da primeira; envolvidos contam todas as
linhas dos grupos repetidos. A igualdade considera os campos originais, sem os
identificadores técnicos de arquivo/linha. Nulos físicos, vazios e marcadores de
ausência são separados. Percentuais têm como denominador todas as linhas do ano.

As regras podem se sobrepor. Data fora do ano é inconsistência; preço alto é um
alerta opcional. `Valor de Compra` vazio pode ser esperado após agosto/2020.
"""),
        celula("code", '''import pandas as pd
from IPython.display import display

assert resultado is not None, "Conclua a análise antes de exibir tabelas."
def ler(nome):
    return pd.read_csv(resultado["tabelas"][nome], keep_default_na=False)

display(ler("duplicados_por_ano"))
nulos = ler("nulos_por_ano")
display(nulos.pivot(index="coluna", columns="ano", values="percentual_ausentes").round(2))
display(nulos)  # Inclui contagens e percentual de nulos físicos.
invalidos = ler("invalidos_por_ano")
display(invalidos.pivot(index="regra", columns="ano", values="percentual").round(2))
display(ler("qualidade_por_ano"))
'''),
        celula("markdown", """## 4. Rankings por estado

O ranking de preços usa média simples de observações distintas, separada por ano,
produto e unidade. Exclui apenas do cálculo preços/datas/UFs inválidos e campos
essenciais ausentes. Não há ponderação por volume vendido nem população.
Exige o mínimo configurado de observações. Empates recebem a mesma posição.
Coberturas diferentes de postos e datas influenciam a comparação.

Escolha ano e produto abaixo. Não compare posições de produtos/unidades distintos.
O ranking de qualidade mostra percentuais de alertas e duplicação, com volumes.
"""),
        celula("code", '''ranking = ler("ranking_precos_uf")
ANO_RANKING = int(ler("duplicados_por_ano")["ano"].max())
PRODUTO_RANKING = "GASOLINA"

display(ranking[(ranking["ano"] == ANO_RANKING) &
                (ranking["produto"] == PRODUTO_RANKING)])
print("Produtos disponíveis:", sorted(ranking["produto"].unique()))
display(ler("cobertura_precos_uf"))
display(ler("ranking_qualidade_uf"))
'''),
        celula("markdown", "## 5. Exemplos de registros sinalizados\n\nAté 20 registros distintos por regra/ano; os valores originais ficam na amostra. Uma observação pode aparecer em mais de uma regra.\n"),
        celula("code", '''amostras = ler("amostras_alertas")
display(amostras.head(50))
print("Arquivo completo da amostra:", resultado["tabelas"]["amostras_alertas"])
'''),
        celula("markdown", "## Metodologia completa\n"),
        celula("code", "METODOLOGIA = " + repr((RAIZ / "reports/metodologia_analise.md").read_text(encoding="utf-8")) + '\nfrom IPython.display import Markdown\n(Path(resultado["pasta"]) / "metodologia.md").write_text(METODOLOGIA, encoding="utf-8")\ndisplay(Markdown(METODOLOGIA))\n'),
    ]
    for i, c in enumerate(cells):
        c["id"] = f"analise-{i:02d}"
    nb = {"nbformat": 4, "nbformat_minor": 5, "cells": cells, "metadata": {
        "colab": {"name": "02_analise_anp_colab.ipynb", "provenance": []},
        "kernelspec": {"display_name": "Python 3", "name": "python3", "language": "python"},
        "language_info": {"name": "python"}}}
    (RAIZ / "notebooks/02_analise_anp_colab.ipynb").write_text(
        json.dumps(nb, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    gerar()
