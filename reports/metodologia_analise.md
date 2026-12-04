# Análise exploratória da bronze ANP

O script `src/analise.py` lê os arquivos indicados no manifesto da coleta concluída. Não altera a bronze e não produz silver/gold. Exporta tabelas de diagnóstico em CSV e Parquet para `reports/analise/<execucao_UTC>/`, junto de um resumo com os parâmetros utilizados.

## Ano e seleção

O ano é o declarado no manifesto/partição, de modo que uma data inválida não desapareça da análise anual. O período é o do manifesto selecionado: não há limite fixo de cinco anos. Assim, uma coleta de 2018–2025 gera o diagnóstico desses oito anos. Por padrão usa a última execução registrada; se ela tiver falhas, a análise recusa prosseguir. Um manifesto específico pode ser informado pelo parâmetro `manifesto`.

## Duplicados

A comparação é exata entre todos os campos originais, incluindo campos excedentes do CSV quando presentes, dentro de cada ano. Não considera identificadores técnicos de linha ou arquivo. Detecta repetições inclusive entre arquivos e lotes diferentes. Diferenças de maiúsculas, espaços ou formatação de preços não são normalizadas nessa comparação.

- `duplicados_excedentes`: soma de `tamanho_do_grupo - 1`. Percentual = excedentes / todos os registros do ano × 100.
- `registros_em_grupos_duplicados`: todos os registros dos grupos com duas ou mais ocorrências. Percentual = envolvidos / todos os registros do ano × 100.

Exemplo: em cinco linhas, se uma observação aparece três vezes e as outras duas são únicas, há duas linhas excedentes (40%) e três envolvidas em duplicação (60%). Coletas do mesmo posto em datas ou produtos diferentes não são duplicadas por esse critério.

## Nulos e ausências

Por coluna e ano, informa separadamente null físico, string vazia/espaços e os marcadores `NA`, `N/A`, `NULL`, `NAN`, `NONE` (sem distinguir caixa e espaços nas bordas). `ausentes_total` é a união dessas três classes. Os percentuais usam todos os registros do ano, incluindo duplicados. Quando uma coluna não existe em um arquivo, a união de esquemas a representa como null na consulta. Isso não muda o arquivo de origem.

`Valor de Compra` vazio pode ser esperado: a documentação da ANP informa que essa série vai até agosto/2020. Portanto, não se deve interpretar automaticamente toda ausência como defeito.

## Datas, preços e outros alertas

- Datas: ausentes; formato diferente de DD/MM/AAAA ou data inexistente (como 31/02/2021); posterior à data de referência; ano diferente do arquivo de origem. A data de referência padrão usa o dia em America/Sao_Paulo e fica registrada no resumo.
- Preço de venda: ausente; não numérico/não finito; zero ou negativo. Aceita ponto ou vírgula como separador decimal, sem separadores de milhar. `inf` e `NaN` não são preços válidos; `NaN` também é um marcador de ausência.
- Preço de compra, quando existe: preenchimentos não numéricos/não finitos e valores não positivos. Ausência não é automaticamente marcada como erro.
- UF: ausência ou valor diferente de uma das 27 siglas, após interpretar espaços nas bordas e caixa para diagnóstico.
- Produto e unidade: ausência.
- Opcionalmente, `limite_preco` adiciona um alerta de preço alto. Não é uma prova de impossibilidade e não exclui observações do ranking por si só. Por padrão está desligado.

Não há idade na ANP, portanto não se verifica idade negativa. Também não se presume que um preço alto seja incorreto. As regras fazem diagnóstico; registros sinalizados permanecem na bronze. Uma linha pode acionar várias regras, de modo que a soma das ocorrências pode exceder o número de registros. `registros_com_alerta` conta a união, sem repetir a mesma linha.

Os percentuais de cada regra usam todos os registros do ano como denominador, incluindo os ausentes. As amostras contêm até 20 registros distintos por regra/ano e podem incluir nomes/endereço de revendas da base pública; não são uma exportação integral de todas as linhas problemáticas.

## Comparação entre UFs

`ranking_precos_uf` separa cada combinação de **ano + produto + unidade**, evitando misturar gasolina, diesel, etanol ou GNV, e preços por litro com preços por m³. Produto, unidade e UF são interpretados com espaços nas bordas removidos e caixa uniforme apenas para agregação. Não há dicionário de equivalência entre grafias ou produtos.

O preço médio é a média simples das **observações distintas**, sem ponderação por vendas, população ou número de habitantes. Duplicados exatos não entram repetidos nesse cálculo. Também informa mediana, mínimo, máximo, dias observados, número de observações distintas e quantidade de registros de origem. Datas inválidas/futuras/fora do ano, preços ausentes/inválidos/não positivos e UF/produto/unidade ausentes ou UF inválida são excluídos somente do cálculo desse ranking. Falhas em preço de compra não excluem um preço de venda válido.

Por padrão são exigidas 30 observações distintas por UF/ano/produto/unidade. O parâmetro `min_observacoes` pode ser alterado. `cobertura_precos_uf` inclui também os grupos abaixo desse limite, com indicação de elegibilidade. Não existe linha para UF sem observações válidas; isso não significa preço zero.

`posicao_mais_barato` começa em 1 para a menor média, e `posicao_mais_caro` começa em 1 para a maior. Empates na média recebem a mesma posição. Compare valores sem arredondar antes de calcular o ranking. Cobertura desigual de postos/datas pode influenciar a comparação: esse resultado descreve a amostra e não um índice oficial de preços por estado.

`ranking_qualidade_uf` compara percentuais de registros com alertas por ano/UF e também mostra duplicação e volume. UF inválida/ausente aparece em um grupo identificado, sem ser atribuída a um estado. Um percentual menor de alertas não significa necessariamente melhor representatividade da pesquisa.

## Memória e execução

Usa DuckDB com banco e arquivos temporários no disco local do Colab, limite de memória configurável e duas threads. A [documentação do DuckDB](https://duckdb.org/docs/stable/guides/performance/how_to_tune_workloads) descreve o uso de disco para operações maiores que a memória. O limite não representa um teto absoluto para a memória de todo o processo. É necessário espaço temporário local; a bronze pode permanecer no Drive. Somente agregados e amostras limitadas são convertidos para pandas.

Exemplo, depois de disponibilizar o script no Colab:

```python
from src.analise import executar_analise

resultado = executar_analise(
    raiz="/content/drive/MyDrive/Projeto_BigData",
    memoria="2GB",
    min_observacoes=30,
)
```
