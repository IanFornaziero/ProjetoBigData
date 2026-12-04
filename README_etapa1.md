## Parte 1 — reprodução do trabalho concluído
Deixei aqui para caso queira rodar a etapa 1 por aqui, mas o readme enviado para a etapa 1 está correto para esse também.

O recorte configurado é **2018–2025**, Brasil, apenas combustíveis automotivos: gasolina, etanol, diesel e GNV, com suas variantes. GLP não entra na coleta. A raiz das quatro partes é:

```text
/content/drive/MyDrive/Projeto_BigData
```

## Antes da primeira execução

Abra ou envie `Etapa1.ipynb` ao Colab. Os scripts e a malha dos mapas estão incluídos nele.

| Célula identificada no notebook | Arquivo criado anteriormente | Ajuste no carregador |
| --- | --- | --- |
| **2.1 — Cria uma cópia na pasta do projeto** | A célula 2 grava `/content/coleta.py` | Substituir as duas ocorrências de `/content/coleta_anp.py` por `/content/coleta.py` |
| **9 — Realiza a análise** | A célula 8 grava `/content/analise.py` | Substituir as duas ocorrências de `/content/analise_anp.py` por `/content/analise.py` |

As linhas correspondentes devem ficar assim, mantendo o restante das células:

```python
# Célula 2.1
shutil.copy2("/content/coleta.py", RAIZ / "src/coleta.py")
spec = importlib.util.spec_from_file_location("coleta_anp", "/content/coleta.py")

# Célula 9
shutil.copy2("/content/analise.py", RAIZ / "src/analise.py")
spec = importlib.util.spec_from_file_location("analise_anp", "/content/analise.py")
```

Os nomes dos módulos (`coleta_anp` e `analise_anp`) podem permanecer: o ajuste necessário é o caminho do arquivo. Temporários de outras execuções podem esconder essa diferença; em uma sessão nova eles não existem. Na revisão da Parte 1, esses ajustes foram documentados no README; `Etapa1.ipynb` e suas saídas foram preservados, inclusive durante a ampliação da Parte 2.

## Ordem de execução no Colab

A numeração abaixo é a dos **títulos escritos no notebook** (`Célula 0`, `Célula 1` etc.), não a posição física no arquivo nem o contador de execução do Colab.

1. Execute a **célula 0**, que instala todas as dependências de uma vez: requests, BeautifulSoup, PyArrow, pandas, DuckDB e Plotly.
2. Na **célula 1**, mantenha `USAR_DRIVE=True`, autorize a montagem do Drive e confira a raiz, os anos e os parâmetros da coleta.
3. Execute as células na ordem da tabela, aplicando antes os dois ajustes de caminhos acima.
4. Confira o resumo de cada fase antes de avançar. Análise e silver exigem manifesto de coleta concluído; a gold usa uma silver concluída.

| Parte | Células do roteiro | O que executar e conferir |
| --- | --- | --- |
| Coleta / bronze | **1–6**, incluindo **2.1** | Configura o recorte, grava/importa o coletor, salva o dicionário, baixa/converte arquivos e mostra metadados, volume e comparação CSV × Parquet. |
| Análise exploratória | **7–13** | Configura/grava o analisador, executa o diagnóstico e exibe duplicados, ausências, inválidos, rankings e amostras. A célula 13 exibe e salva a metodologia. |
| Tratamento / silver | **14–18** | Configura, grava e executa o tratamento; mostra tipos e log de limpeza; salva a metodologia. |
| Cálculos / gold | **19–22** | Configura período/UF, prepara a geometria dos mapas, grava o script e executa os cálculos em processo separado. |
| Visualização e consulta | **23–34** | Exibe os dez itens, consulta tabelas derivadas e salva a metodologia das visualizações. |

Logo após a **célula 22**, execute também a célula de código **sem título próprio** que define `mostrar()` e `tabela()`. As células 23–33 dependem dela.

Embora a seção de análise seja apresentada como opcional no texto do notebook, a silver importa funções de `analise.py`. Se pular os diagnósticos, execute pelo menos a **célula 8**, que grava `/content/analise.py`, antes das células 15–16. Para reproduzir o trabalho inteiro, execute também os diagnósticos.

As variáveis `resultado`, `MEMORIA` e outras configurações são reutilizadas nas fases. Exiba os resultados de cada parte antes de executar a próxima. Para rever uma saída antiga, consulte os arquivos salvos ou reexecute a fase correspondente.

## Parâmetros encontrados no notebook completo

| Local | Configuração | Uso |
| --- | --- | --- |
| Célula 1 | `ANO_INICIO=2018`, `ANO_FIM=2025`, `GRUPOS=("ca",)` | Oito anos, dois semestres por ano: **16 recursos oficiais** esperados. |
| Célula 1 | `TAMANHO_LOTE=50_000` | Tamanho dos lotes da conversão CSV → Parquet. |
| Célula 1 | `MEDIR_LEITURA=True` | Três leituras completas de cada formato; aumenta o tempo da coleta. |
| Célula 7 | `MANIFESTO=None`, `MEMORIA="2GB"`, `MIN_OBSERVACOES=30` | Última coleta registrada; memória do DuckDB e mínimo de observações para o ranking exploratório. |
| Célula 14 | `MANIFESTO=None`, **`MEMORIA="5GB"`** | Valor configurado pelo autor para a silver. Ajuste conforme a RAM disponível; o limite do DuckDB não é um teto absoluto para todo o processo. |
| Célula 19 | `SNAPSHOT=None` | Última silver concluída. Para outra execução, informe sua pasta. |
| Célula 19 | `ANO_INICIO=2018`, `ANO_FIM=2025`, `ANO_DESTAQUE=2025`, `UF="SP"` | Período dos cálculos, ano de destaque e estado dos gráficos específicos. |
| Célula 19 | `MIN_OBSERVACOES=30`, `MEMORIA="1GB"`, `PASTA_TRABALHO="/content"` | Cobertura mínima e recursos da geração da gold. Mantenha o trabalho temporário no disco local. |

`DATA_REFERENCIA=None` usa o dia da execução em `America/Sao_Paulo` para identificar datas futuras. Informe uma data fixa, como `"2026-11-15"`, se quiser repetir exatamente esse critério em outra data.

Se alterar o período, confira tanto a configuração da coleta na célula 1 quanto a das visualizações na célula 19. Análise e silver seguem o recorte do manifesto.

## Conteúdo das camadas

**Bronze:** CSVs/ZIPs recebidos e conversão para Parquet, com todos os campos originais como string. Preserva vazios, literais como `NA`, erros de conteúdo, espaços e duplicados. Linhas curtas/longas são mantidas com anotação técnica; problemas que impedem interpretar o CSV geram falha explícita. O recorte usa ano/semestre declarado nos links, sem filtrar datas das linhas.

O coletor usa apenas arquivos semestrais, evitando sobreposição com os mensais. Tem repetição de downloads interrompidos, arquivos temporários e recibos SHA-256. A retomada verifica/reutiliza arquivos concluídos, sem atualizar automaticamente o conteúdo remoto da mesma URL. Para outro snapshot de coleta, use outra raiz, preservando a anterior.

O benchmark compara parsing CSV e leitura Arrow em lotes, com contagens conferidas. A redução compara **CSV descompactado × Parquet**, não ZIP × Parquet. Cache, ordem das leituras e armazenamento influenciam os tempos.

**Silver:** nomes em snake_case, textos selecionados padronizados, esquemas harmonizados e datas/preços tipados. **CNPJ e CEP continuam strings**, preservando zeros e pontuação. Datas usam `DATE`; preços, `DECIMAL(18,4)`; indicadores de qualidade, booleanos.

Ausências viram null, sem imputação. Valores inválidos nos campos tipados ficam null e sinalizados. Duplicados excedentes, inconsistências e outliers são marcados, mantendo os registros. Outliers usam cercas de 1,5 IQR por ano/produto/UF/unidade, com pelo menos 30 observações válidas e distintas e IQR positivo. Ano, mês e região calculada pela UF são adicionados. O tratamento usa somente os dados coletados da ANP, sem integração com cadastro municipal. Totais antes/depois permanecem iguais pela política de marcação; contagens do log podem se sobrepor.

**Gold:** base analítica com data, ano, UF, produto, unidade, CNPJ, bandeira, preços, flags necessárias e identificadores de origem quando disponíveis. Acrescenta `elegivel_preco`, `competencia`, `bandeira_analise`, `acrescimo_compra_venda_pct` e `diferenca_venda_compra_unitaria`. Campos completos de endereço e CEP permanecem na silver. A escrita é sequencial, com um Parquet por `ano_origem`.

Médias, percentuais, quartis e métricas de cobertura ficam em tabelas Parquet persistentes, além das variáveis dos gráficos. As tabelas agregadas têm cópias CSV nos relatórios. A geração copia a silver uma vez para o disco local, materializa as colunas necessárias e só depois publica as saídas no Drive. Mostra etapas e sinal de atividade a cada 15 segundos. O processo pesado é separado do kernel e tem encerramento controlado ao interromper a célula. É necessário espaço para entrada, banco temporário e saídas.

## Visualizações incluídas

| Célula | Item | Recorte e interpretação |
| --- | --- | --- |
| 23 | Aumento nacional desde 2018 — linhas | Média simples das médias das mesmas UFs em todos os anos; variação nominal sobre o ano-base. |
| 24 | Etanol × gasolina — barras | Quanto o etanol custa menos, com denominador gasolina comum e mesmas UFs comparáveis no período. |
| 25 | Preço médio por UF — mapas | Um mapa por produto/unidade, com seletor de ano. |
| 26 | Aumento anual por UF — mapas | Compara anos consecutivos; o primeiro ano não tem taxa calculada. |
| 27 | Preços por bandeira — barras horizontais | Gasolina e etanol em SP/2025, em gráficos separados. |
| 28 | Acréscimo de venda sobre compra — barras | SP, **2018 a agosto/2020**, compra e venda dos mesmos registros válidos, por bandeira/produto/unidade. Não é lucro líquido. |
| 29 | Crescimento dos registros — barras | Cobertura da pesquisa por ano de origem, não consumo. |
| 30 | Dispersão dos preços — boxplot | Gasolina comum por UF em 2025; quartis exatos e contagens de extremos salvas. |
| 31 | Evolução mensal — linhas | SP, por combustível/unidade; marcadores de maiores altas/quedas e tabela de variações. |
| 32 | Qualidade antes/depois — barras agrupadas | Total, válidos e válidos sem duplicados; mede elegibilidade, não remoção física de linhas. |

A célula 33 consulta as tabelas personalizadas; a 34 exibe a metodologia. Preços dos gráficos excluem registros inválidos e duplicados excedentes, mantendo outliers positivos. Compra ausente após agosto/2020 não é substituída por zero.

Todos os aumentos são nominais, sem correção por inflação. A “média nacional” dá pesos iguais às UFs, sem ponderar consumo; é a estatística definida neste trabalho. O painel fixo exige cobertura em todos os anos: sem painel suficiente, informa ausência de dados, sem inventar uma série.

Unidades são agrupadas pela grafia encontrada. As saídas salvas incluem mapas separados de GNV para `R$ / m3` e `R$ / m³`. Essas grafias não são unificadas automaticamente, o que pode separar séries e reduzir a cobertura do painel. Leia as cores com a escala de cada mapa.

A geometria estadual oficial está incluída na célula 20, com verificação por hash, apenas para desenhar os mapas. Não há chamada à API ou integração municipal. Os gráficos são salvos como HTML interativo e JSON Plotly. Preserve `plotly.min.js` junto dos HTMLs ao copiar a pasta para abri-los offline.

## Pastas geradas

Caminhos relativos a `Projeto_BigData` no Drive:

```text
src/                                # cópias dos scripts do notebook
data/
  bronze/anp/
    originais/<recurso>/             # CSV/ZIP + recibo de download
    csv/<recurso>/                   # CSV extraído de ZIP
    parquet/grupo=ca/ano=.../semestre=.../
    metadados/
      metadados_anp.pdf
      conversoes/                   # checkpoints
      execucoes/<execucao_UTC>/      # HTML da fonte, manifesto, metadados e resumo
      ultima_execucao.json
  silver/anp/
    <execucao_UTC>/ano=.../uf_particao=.../*.parquet
    ultima_execucao.json
  gold/anp/<execucao_UTC>/
    observacoes_enriquecidas/ano_origem=.../parte.parquet
    *.parquet                       # médias, percentuais, quartis e cobertura
    resumo.json
reports/
  dicionario_dados.md
  ambiente_<instante>.json
  analise/<execucao_UTC>/            # qualidade, rankings, amostras e metodologia
  tratamento/<execucao_UTC>/         # log_limpeza.csv, tipos_silver.csv, limites IQR
  visualizacoes/<execucao_UTC>/      # HTML, JSON Plotly, CSVs, resumo e metodologia
```

O manifesto da bronze lista os arquivos do recorte e seus estados. Análise/silver consultam a última execução registrada, salvo quando `MANIFESTO` é informado. A gold usa o ponteiro da silver ou o parâmetro `SNAPSHOT`. Não concatene snapshots de execuções diferentes.

O log da gold fica temporariamente em `/content/resultado_vis_<data_hora>.log`. `ARQUIVO_RESULTADO`, definido na célula 22, aponta para o JSON local de resultado; o log usa o mesmo nome com extensão `.log`. Para consultar o mais recente:

```python
from pathlib import Path

logs = sorted(Path("/content").glob("resultado_vis_*.log"))
if logs:
    print(logs[-1])
    print("\n".join(logs[-1].read_text(encoding="utf-8").splitlines()[-40:]))
else:
    print("Nenhum log encontrado nesta sessão.")
```

`/content` é temporário; os resultados publicados em `Projeto_BigData` ficam no Drive. O resumo concluído só é publicado depois das cópias. Pastas de execução parcial não devem ser usadas como resultado final.

## Retomar ou executar somente uma parte

- **Coleta:** configurações, gravação/importação do script e célula 4. Arquivos concluídos são verificados e reutilizados. Confira zero recursos com erro antes de seguir.
- **Análise com bronze existente:** instalação, células 7–9 e consultas 10–13. Confira raiz e manifesto.
- **Silver com bronze existente:** instalação, célula 8 para gravar o auxiliar `analise.py`, e células 14–18. A célula 16 copia os dois scripts para `src`.
- **Gold com silver existente:** instalação, células 19–22, célula sem título das funções de exibição e células 23–34. A coleta existente é reutilizada.

Reexecutar silver/gold cria novos snapshots, sem apagar os anteriores automaticamente. Mantenha `PASTA_TRABALHO="/content"` na gold. Uma sessão encerrada pode perder os temporários; a próxima execução fará a cópia local novamente.

## Resultados salvos e limites da revisão

As saídas armazenadas em `Etapa1.ipynb` registram:

| Indicador | Resultado salvo |
| --- | ---: |
| Período | 2018–2025 |
| Recursos concluídos / esperados | 16 / 16 |
| Recursos com erro | 0 |
| Registros bronze e analisados | 7.017.637 |
| Registros antes/depois da silver | 7.017.637 / 7.017.637 |
| CSVs / Parquets bronze | 16 / 16 |
| Redução CSV descompactado → Parquet | 85,10% |

Esses números vêm das **saídas salvas pelo autor**, não de uma nova coleta nesta revisão. O log salvo da gold também registra conclusão e publicação. Não há saída de erro armazenada, mas isso não elimina os ajustes de nomes necessários para uma sessão limpa.

Foram lidos os 78 blocos e verificada a sintaxe das células Python/scripts sem executá-los. As metodologias incorporadas nas células 13 e 34 têm referências antigas: a 13 cita `Projeto_ANP`, e a 34 descreve gold com todos os campos/partição por ano e UF. O código atual usa `Projeto_BigData` e gold analítica por `ano_origem`, como neste README. Consulte os critérios atualizados em [análise](reports/metodologia_analise.md), [tratamento](reports/metodologia_tratamento.md) e [visualizações](reports/metodologia_visualizacoes.md).

## Arquivos auxiliares

Os notebooks separados continuam disponíveis como alternativas por fase:

- [01 — Coleta](notebooks/01_coleta_anp_colab.ipynb).
- [02 — Análise exploratória](notebooks/02_analise_anp_colab.ipynb).
- [03 — Tratamento](notebooks/03_tratamento_anp_colab.ipynb).
- [04 — Visualizações](notebooks/04_visualizacoes_anp_colab.ipynb).

O notebook 01 e `src/coleta.py` ainda têm **2021–2025** como padrão; altere explicitamente para 2018–2025 se usá-los para reproduzir o recorte final. O `Etapa1.ipynb` contém sua própria cópia dos scripts e não é regenerado automaticamente pelos geradores dos notebooks separados.

`requirements.txt` lista as dependências para ambientes Python; no Colab, a célula 0 faz a instalação. Os scripts em `src/` e os testes descritos em [reports/validacao.md](reports/validacao.md) dão suporte ao desenvolvimento. Dados grandes são ignorados pelo Git e recriados pela coleta ou mantidos no Drive.

## Fonte e documentação

- [Série histórica oficial da ANP](https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/serie-historica-de-precos-de-combustiveis).
- [Metadados da fonte](https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/arquivos/shpc/metadados-serie-historica-precos-combustiveis-1.pdf) e [dicionário do projeto](reports/dicionario_dados.md).
- A declaração de licença capturada na coleta fica em `fonte.json`; a declaração do rodapé do site deve ser distinguida de uma licença específica do dataset.

O escopo implementado usa somente os dados da ANP, sem integração com segunda fonte, conforme a decisão do autor. A malha dos mapas é um recurso geométrico de exibição. Conserve originais, hashes e metadados para identificar o snapshot: a fonte pode revisar arquivos nas mesmas URLs.