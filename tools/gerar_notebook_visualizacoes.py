import base64
import json
from pathlib import Path

from gerar_notebook import celula

RAIZ=Path(__file__).resolve().parents[1]


def gerar():
    malha=base64.b64encode((RAIZ/'resources/mapas/ufs.geojson.gz').read_bytes()).decode('ascii')
    recibo=json.loads((RAIZ/'resources/mapas/ufs.fonte.json').read_text(encoding='utf-8'))
    cells=[
        celula('markdown', '''# ANP — visualizações e colunas analíticas

Execute após concluir a silver. Salva observações enriquecidas e tabelas calculadas
na gold, além de gráficos interativos em HTML/JSON e tabelas CSV para o relatório.
As camadas anteriores permanecem preservadas. O padrão é 2018–2025, SP e destaque 2025.

Escolhas aprovadas: item 5 com barras de preços por bandeira; item 6 com compra/venda
no período disponível de 2018 a agosto de 2020. Não há estimativa de lucro líquido.
'''),
        celula('code',"%pip -q install 'duckdb>=1.1,<2' 'pyarrow>=17,<27' 'pandas>=2.2,<4' 'plotly>=5.24,<7'\n"),
        celula('markdown','## 1. Configuração\n\nUse a mesma raiz da silver. `SNAPSHOT = None` seleciona sua última execução concluída. O mínimo de observações é aplicado por grupo; reduza apenas com justificativa para testes pequenos.\n'),
        celula('code','''from pathlib import Path
from google.colab import drive
drive.mount("/content/drive")

RAIZ=Path("/content/drive/MyDrive/Projeto_BigData")
SNAPSHOT=None
ANO_INICIO=2018
ANO_FIM=2025
ANO_DESTAQUE=2025
UF="SP"
MIN_OBSERVACOES=30
MEMORIA="1GB"
PASTA_TRABALHO="/content"  # Disco local; não use uma pasta do Drive aqui.
'''),
        celula('markdown','## 2. Malha estadual para os mapas\n\nA geometria oficial está incluída e é verificada por hash. Ela serve só ao desenho dos estados; não há consulta à API nem alteração na silver.\n'),
        celula('code','MALHA_GZIP_BASE64='+repr(malha)+'\nFONTE_MALHA='+repr(recibo)+'''
import base64
import gzip
import hashlib
import json

dados=gzip.decompress(base64.b64decode(MALHA_GZIP_BASE64))
assert hashlib.sha256(dados).hexdigest()==FONTE_MALHA["sha256"]
GEOMETRIA=Path("/content/ufs_anp.geojson")
GEOMETRIA.write_bytes(dados)
'''),
        celula('markdown','## 3. Script\n'),
        celula('code','%%writefile /content/visualizacoes_anp.py\n'+(RAIZ/'src/visualizacoes.py').read_text(encoding='utf-8')),
        celula('markdown','## 4. Calcular e salvar\n\nA silver é copiada uma vez para o disco local, e as saídas são calculadas lá antes do envio ao Drive. A gold guarda as colunas analíticas e os identificadores disponíveis, por ano; endereços e demais campos completos continuam na silver. Haverá mensagens de etapa e de atividade a cada 15 segundos. O processamento roda em processo separado: interromper esta célula solicita seu encerramento, com encerramento forçado se necessário. Requer espaço local para entrada, banco temporário e saídas.\n'),
        celula('code','''import importlib.util
import shutil
import sys

(RAIZ/"src").mkdir(parents=True,exist_ok=True)
shutil.copy2("/content/visualizacoes_anp.py",RAIZ/"src/visualizacoes.py")
spec=importlib.util.spec_from_file_location("visualizacoes_anp","/content/visualizacoes_anp.py")
vis=importlib.util.module_from_spec(spec)
sys.modules[spec.name]=vis
spec.loader.exec_module(vis)
resultado=None
CONFIG=dict(raiz=str(RAIZ),snapshot=str(SNAPSHOT) if SNAPSHOT else None,
    geojson=str(GEOMETRIA),ano_inicio=ANO_INICIO,ano_fim=ANO_FIM,
    ano_destaque=ANO_DESTAQUE,uf=UF,min_observacoes=MIN_OBSERVACOES,
    memoria=MEMORIA,pasta_trabalho=PASTA_TRABALHO)
from datetime import datetime
ARQUIVO_RESULTADO=Path("/content")/("resultado_vis_"+datetime.now().strftime("%Y%m%d_%H%M%S%f")+".json")
resultado=vis.executar_em_processo(CONFIG,"/content/visualizacoes_anp.py",ARQUIVO_RESULTADO)
print("Gold:",resultado["gold"])
print("Gráficos e CSV:",resultado["pasta"])
(Path(resultado["pasta"])/"malha_fonte.json").write_text(json.dumps(FONTE_MALHA,indent=2),encoding="utf-8")
'''),
        celula('code','''import plotly.io as pio
import pandas as pd
from IPython.display import display

pio.renderers.default="colab"
assert resultado is not None
def mostrar(prefixo):
    for nome,arquivo in resultado["graficos"].items():
        if nome.startswith(prefixo):
            print(nome, "—",resultado["status_graficos"][nome])
            pio.read_json(arquivo).show()
def tabela(nome):
    return pd.read_parquet(resultado["tabelas"][nome])
'''),
    ]
    secoes=[
        ('01','1. Aumento nacional desde o ano-base','Média simples das médias das mesmas UFs em todos os anos; variação nominal, não corrigida pela inflação.'),
        ('02','2. Quanto o etanol custa menos que a gasolina?','Diferença percentual com denominador gasolina comum e mesmas UFs comparáveis ao longo dos anos.'),
        ('03','3. Preço médio por combustível e UF','Mapas por produto/unidade, com seletor de ano. Observe a escala de cada mapa e a quantidade de observações.'),
        ('04','4. Aumento anual por combustível e UF','Compara anos consecutivos. O primeiro ano não tem percentual. Vermelho representa aumento e azul, queda.'),
        ('05','5. Preços por bandeira — SP/2025','Barras ordenadas permitem comparar médias; pizza representaria partes de um total e não atende a essa comparação.'),
        ('06','6. Acréscimo de venda sobre compra por bandeira','Período disponível: 2018 a agosto de 2020, SP. Compra e venda dos mesmos registros válidos, separados por produto/unidade. Não é lucro líquido.'),
        ('07','7. Crescimento dos registros da pesquisa','Indicador de cobertura da amostra, incluindo repetições presentes na fonte. Não representa crescimento de consumo.'),
        ('08','8. Dispersão da gasolina por UF','Boxplots de 2025 calculados com todas as observações elegíveis. Quantis e contagens de extremos estão salvos na gold.'),
        ('09','9. Evolução mensal em SP','Triângulos marcam a maior alta positiva e a maior queda negativa do ano. O percentual compara meses consecutivos.'),
        ('10','10. Qualidade antes/depois','As barras representam conjuntos sobrepostos. A silver mantém todas as linhas; o que muda é a elegibilidade para análise.'),
    ]
    for numero,titulo,explicacao in secoes:
        cells.append(celula('markdown','## '+titulo+'\n\n'+explicacao+'\n'))
        fonte='mostrar('+repr(numero)+')\n'
        if numero=='09':
            fonte+='display(tabela("maiores_variacoes_mensais"))\n'
        if numero=='10':
            fonte+='display(tabela("qualidade_anual"))\n'
        cells.append(celula('code',fonte))
    cells.extend([
        celula('markdown','## Consultar as colunas calculadas\n\nO exemplo lê uma tabela agregada. As observações completas enriquecidas ficam na subpasta `observacoes_enriquecidas` da gold; consulte-as em lotes ou com DuckDB.\n'),
        celula('code','display(tabela("media_nacional"))\ndisplay(tabela("precos_uf_ano").head(30))\nprint(json.dumps(resultado["tabelas"],ensure_ascii=False,indent=2))\n'),
        celula('markdown','## Metodologia e fórmulas\n'),
        celula('code','METODOLOGIA='+repr((RAIZ/'reports/metodologia_visualizacoes.md').read_text(encoding='utf-8'))+'\nfrom IPython.display import Markdown\n(Path(resultado["pasta"])/"metodologia.md").write_text(METODOLOGIA,encoding="utf-8")\ndisplay(Markdown(METODOLOGIA))\n'),
    ])
    for i,c in enumerate(cells):
        c['id']=f'vis-{i:02d}'
    nb={'nbformat':4,'nbformat_minor':5,'cells':cells,'metadata':{
        'colab':{'name':'04_visualizacoes_anp_colab.ipynb','provenance':[]},
        'kernelspec':{'display_name':'Python 3','name':'python3','language':'python'},'language_info':{'name':'python'}}}
    (RAIZ/'notebooks/04_visualizacoes_anp_colab.ipynb').write_text(json.dumps(nb,ensure_ascii=False,indent=1)+'\n',encoding='utf-8')


if __name__=='__main__':
    gerar()
