# Visualizações e colunas analíticas ANP

O notebook 04 lê um único snapshot concluído da silver na raiz `/content/drive/MyDrive/Projeto_BigData`. O padrão é 2018–2025, destaque 2025 e UF SP. As saídas são novas: não modificam bronze ou silver. Dados grandes são consultados com DuckDB e disco temporário; somente agregados chegam ao pandas/Plotly. Outliers positivos são mantidos; o preço dos gráficos exige `NOT registro_invalido AND NOT duplicado_excedente`, preço positivo e data preenchida. O mínimo padrão para cada grupo é 30 observações (configurável). Sem dados suficientes, há aviso no gráfico e no resumo, sem criar valores estimados.

## Onde ficam as colunas personalizadas

`data/gold/anp/<execucao>/observacoes_enriquecidas/` guarda uma base analítica com data, ano, UF, produto, unidade, CNPJ, bandeira, preços, flags necessárias e identificadores de origem quando disponíveis. Acrescenta `elegivel_preco`, `competencia`, `bandeira_analise`, `acrescimo_compra_venda_pct` e `diferenca_venda_compra_unitaria`. Os dois campos de compra/venda só são calculados em pares válidos de 2018 até 31/08/2020. CNPJ continua string. CEP, endereço e demais campos completos continuam preservados na silver, sem duplicação desnecessária na gold. A escrita agora é sequencial, com um Parquet por `ano_origem`, para reduzir buffers e arquivos simultâneos.

As métricas agregadas são colunas persistentes nas tabelas Parquet da mesma pasta gold. Cópias CSV ficam em `reports/visualizacoes/<execucao>/`. Não se repetem percentuais nacionais em milhões de observações individuais: cada métrica é salva na granularidade correta.

| Item | Tabela e colunas principais | Critério |
| --- | --- | --- |
| 1 | media_nacional: preco_medio_nacional, preco_base, aumento_desde_base_pct, ufs_painel | Média simples das médias anuais das UFs, por produto/unidade. As UFs devem ter observações elegíveis em **todos os anos** do recorte: painel fixo. Variação = 100×(média do ano / média do ano-base − 1). Ano-base tem 0%. |
| 2 | etanol_gasolina: media_etanol, media_gasolina, etanol_mais_barato_pct | Médias das mesmas UFs, presentes em ambos os combustíveis em todos os anos. 100×(gasolina − etanol)/gasolina. Usa GASOLINA comum, sem misturar aditivada. É diferença de preços, não de rendimento energético ou recomendação de abastecimento. Não exige o mesmo posto/data. |
| 3 | precos_uf_ano: preco_medio_uf, preco_mediano, observacoes | Mapa por combustível/unidade com seletor de ano; escala fixa ao longo dos anos do mesmo mapa. Não compare cores entre mapas com escalas distintas. |
| 4 | precos_uf_ano: ano_anterior, preco_anterior, variacao_anual_pct | 100×(média atual / média anterior − 1), somente com anos consecutivos. O primeiro ano não tem taxa calculada. Escala divergente centrada em zero distingue aumentos e quedas. Aumento desde o ano-base também está salvo. |
| 5 | precos_bandeira: preco_medio, preco_mediano, observacoes | Duas barras horizontais ordenadas, gasolina e etanol, SP/2025. Barras substituem pizza com aprovação do usuário: médias não são partes de um total. Bandeira ausente é SEM INFORMACAO. Cobertura de postos/bairros pode explicar diferenças. |
| 6 | acrescimo_por_bandeira: compra_media, venda_media, acrescimo_sobre_compra_pct, pares_validos | SP, 2018–agosto/2020, conforme aprovação do usuário. Compra e venda dos mesmos registros válidos, por bandeira/produto/unidade. 100×(venda média / compra média − 1). A média dos percentuais individuais também é salva separadamente; as duas fórmulas não são iguais. Não representa lucro líquido e não inventa valores de compra em 2025. |
| 7 | cobertura_anual: registros, registros_anteriores, crescimento_registros_pct, cnpjs_observados | Todos os registros da silver por ano de origem (mesma quantidade da bronze nesta política de tratamento), incluindo duplicados/inválidos. Percentual calculado só para anos consecutivos. CNPJs distintos são informação complementar, sem validação cadastral. Não mede consumo, vendas ou número de postos existentes no Brasil. |
| 8 | dispersao_gasolina: q1, mediana, q3, iqr, limite_inferior, limite_superior, extremos | Gasolina comum por UF em 2025. Boxplots com quantis exatos de todas as observações elegíveis, sem amostra aleatória. Bigodes são os valores observados mais extremos dentro das cercas de 1,5 IQR. Extremos são contados na tabela, sem desenhar milhões de pontos. |
| 9 | evolucao_mensal: preco_medio, preco_anterior, variacao_mensal_pct; maiores_variacoes_mensais | SP, separado por combustível/unidade. Média simples das observações mensais. Percentual apenas entre meses consecutivos. Maior alta positiva e maior queda negativa por ano aparecem com triângulos; empates são preservados. Janeiro pode ser comparado a dezembro do ano anterior, se disponível. |
| 10 | qualidade_anual: total_bronze, validos_apos_tratamento, validos_sem_duplicados, aptos_pct | Barras agrupadas, não empilhadas: são conjuntos sobrepostos. A silver mantém todas as linhas, então o gráfico compara elegibilidade, não exclusão física. Total de origem, válidos e válidos sem duplicados são mostrados por ano de origem. |

## Interpretação e cobertura

Todos os preços e aumentos são **nominais**, sem correção por inflação. Uma mudança no conjunto de postos/datas observados pode afetar as médias mesmo com painel fixo de UFs. A média nacional aqui é uma estatística da amostra com pesos iguais por UF, não uma média oficial da ANP nem ponderada por consumo. Os grupos UF/ano abaixo do mínimo configurado não entram nas médias nem no painel. Se não existir painel completo, o gráfico nacional fica sem dados; isso é registrado, sem alterar silenciosamente a definição.

O período do título não garante todos os meses: confira contagens e tabelas de cobertura. Não são interpolados anos ou meses ausentes. Estados sem dados elegíveis não recebem zero. Comparações por bandeira descrevem a amostra, sem isolar efeitos de localização ou composição dos postos. Valores exibidos podem ser arredondados, mas cálculos usam os valores sem arredondamento prévio.

## Mapas e arquivos

As [malhas estaduais simplificadas oficiais](https://servicodados.ibge.gov.br/api/docs/malhas?versao=3) ficam compactadas em `resources/mapas/` com recibo/hash. São usadas apenas para desenhar os estados; a silver continua exclusivamente ANP, sem cadastro municipal ou chamada de API. O notebook inclui essa malha para evitar dependência da disponibilidade do serviço durante sua execução. Plotly usa mapa de fundo branco, sem tiles externos.

Cada gráfico é salvo como HTML interativo e JSON Plotly. O arquivo `plotly.min.js` fica junto dos HTMLs; conserve-o ao copiar a pasta para abrir os gráficos offline. O notebook também permite exibir os gráficos diretamente no Colab. Os mapas têm um arquivo por produto/unidade e seletor de ano; portanto, dez itens geram mais de dez arquivos. Arquivos vazios de dados mostram aviso, não um gráfico de zeros. O resumo registra cada saída e seu status.

Antes de exportar, os valores ausentes do pandas/numpy na figura (incluindo `customdata` dos hovers) são normalizados para `null` JSON. Datas permanecem datas ISO, e lacunas de preço não viram zero. Essa adaptação é exclusiva da representação do gráfico; não altera as tabelas Parquet/CSV. A exportação é compatível com os motores `json` e `orjson` do Plotly.

Para reproduzir, instale `requirements.txt` e use o notebook autocontido `04_visualizacoes_anp_colab.ipynb`. Para atualizar o notebook após editar o script/metodologia, rode `python tools/gerar_notebook_visualizacoes.py`.

## Execução no Colab e interrupção

O notebook executa o processamento num processo Python separado do kernel. Ele copia os Parquets da silver uma vez para o disco local, materializa somente as colunas necessárias no DuckDB e grava as saídas localmente. Só depois copia gold/relatórios para o destino. O [Colab recomenda reduzir leituras e escritas diretamente no Drive](https://research.google.com/colaboratory/faq.html#drive-mount-slow), pois arquivos podem estar distantes do ambiente e muitas operações pequenas podem atingir limites de I/O.

O padrão é `MEMORIA="1GB"`, uma thread SQL e `PASTA_TRABALHO="/content"`. O limite de memória do DuckDB não limita absolutamente toda a memória do processo. É necessário disco local para entrada, banco temporário e saídas; o script informa bytes da entrada e espaço livre e faz uma verificação preliminar. Essa verificação é estimativa, não garantia de espaço suficiente para qualquer base.

Mensagens indicam cópia, cálculo, gravação e publicação. A cada 15 segundos há sinal de atividade com a etapa atual; isso não é uma estimativa de percentual da consulta. O `.log` junto do arquivo local de resultado registra a saída completa. A interrupção da célula solicita encerramento do processo pesado e força o encerramento se ele não terminar em cinco segundos. Em uma sessão já travada, pode ser necessário reiniciar o ambiente antes de executar a nova versão; isso não modifica os dados da bronze/silver no Drive.

O resumo com status concluído só é enviado depois que todos os arquivos foram copiados. Uma publicação interrompida pode deixar uma pasta parcial, que não deve ser usada como execução concluída. Ao cancelar à força ou encerrar a VM, diretórios temporários podem permanecer até a limpeza/reinicialização do ambiente. Não são removidos arquivos anteriores da gold automaticamente.
