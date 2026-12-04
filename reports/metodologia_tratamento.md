# Etapa 3 — decisões de tratamento e camada silver

Raiz no Colab: `/content/drive/MyDrive/Projeto_BigData`. O notebook `03_tratamento_anp_colab.ipynb` lê o manifesto completo da coleta; o período vem dele (por exemplo, 2018–2025). Arquivos mudados de pasta são procurados na bronze da nova raiz. Não se altera a bronze ANP.

O escopo solicitado é o tratamento exclusivo dos dados coletados da ANP, sem integração com uma segunda fonte.

## Tipos e padronização

Nomes viram snake_case sem acentos. Textos têm espaços nas bordas removidos; UF, região, município, produto e bandeira ficam em maiúsculas. Colunas ausentes entre arquivos são harmonizadas como null por união de esquemas. Colunas novas são mantidas, e colisões de nomes interrompem o processo para revisão.

| Campos | Tipo no tratamento |
| --- | --- |
| cnpj_revenda e cep | VARCHAR / string; preservam zeros e pontuação |
| numero_rua, endereço, revenda e demais identificadores/textos | VARCHAR / string |
| estado_sigla, regiao_sigla, produto, bandeira, unidade_de_medida | VARCHAR / string categórica; codificação de dicionário no Parquet depende do escritor |
| data_coleta | DATE, sem horário |
| valor_de_venda, valor_de_compra | DECIMAL(18,4), sem arredondamento de entradas com mais de quatro casas |
| ano_origem, semestre_origem | SMALLINT e TINYINT |
| ano, mes | Ano de referência e mês derivados; mês TINYINT. Ano é partição e seu tipo na leitura depende da inferência do leitor. |
| Indicadores de qualidade | BOOLEAN |
| registro_origem | Identificador original de linha, BIGINT quando fornecido pela bronze |

O arquivo `tipos_silver.csv` registra o esquema real. Valores numéricos aceitam ponto ou vírgula decimal, sem separador de milhar. Entradas fora da precisão/escala permitida ficam null e sinalizadas; não são arredondadas silenciosamente. CNPJ e CEP não são convertidos em números. Os preços e a data antes da conversão ficam também em campos com sufixo `_original`; a bronze guarda todos os valores originais.

## Ausências e inválidos

Vazios, espaços e marcadores NA, N/A, NULL, NAN e NONE viram null. Não se imputam preços, datas, endereços ou identificadores: isso evitará inventar observações, mas exigirá explicitar denominadores nas análises. `Valor de Compra` vazio após agosto/2020 pode ser esperado segundo a documentação ANP.

Datas inexistentes ou fora do formato DD/MM/AAAA viram null com `data_invalida`. Datas futuras, em relação à referência gravada no resumo, também viram null, com `data_futura`. Datas válidas que não pertencem ao ano/semestre da origem são mantidas com flags de inconsistência. Preços não numéricos, não finitos, não positivos ou fora de DECIMAL(18,4) viram null e são sinalizados.

UF inválida, estrutura irregular e campos essenciais ausentes também são sinalizados. `registro_invalido` representa problemas essenciais de data, preço de venda, UF, produto, unidade ou estrutura. Ele não implica exclusão física. Problemas no preço de compra, região ou outliers têm flags separadas.

## Duplicados e outliers

Registros iguais em todos os campos originais (e excedentes do CSV) dentro de cada ano recebem `duplicado_excedente` a partir da segunda ocorrência. Campos de controle não fazem parte da igualdade. A comparação ocorre antes da padronização; duplicados que surgiriam somente por normalização não são removidos nem marcados como exatos por essa regra.

Outliers usam cercas de Tukey: abaixo de Q1 − 1,5×IQR ou acima de Q3 + 1,5×IQR, por ano/produto/UF/unidade. Exigem ao menos 30 observações válidas e distintas, com IQR > 0. Limites são calculados sem duplicados excedentes e sem registros inválidos. Outliers são marcados, sem remover nem substituir seus preços, porque extremos podem representar observações reais. Os limites ficam em `limites_iqr.parquet`.

## Variáveis derivadas

São adicionados ano, mês, região calculada e nome da região, com base nas datas e UFs da própria ANP. A sigla de região da fonte é preservada e comparada ao mapeamento de UFs. Não há consulta a outra fonte, código municipal acrescentado nem junção externa. O município permanece como texto padronizado da ANP. Não existe variável de idade nesta base.

## Saídas e uso

- Silver: `data/silver/anp/<execucao_UTC>/ano=.../uf_particao=.../*.parquet`.
- Ponteiro da última execução concluída: `data/silver/anp/ultima_execucao.json`.
- Relatórios: `reports/tratamento/<execucao_UTC>/` com log de decisões, tipos, resumo e limites IQR.

Cada execução gera um snapshot novo. Não leia todas as execuções juntas: use apenas a pasta indicada no resumo. O ponteiro é atualizado depois do sucesso; uma pasta parcial não é resultado concluído. A silver mantém as linhas com flags, conforme a alternativa de **marcar** permitida pelo trabalho. Por isso, o total antes/depois permanece igual. O log informa linhas afetadas por regra; essas contagens se sobrepõem.

Para análises que exigem observações válidas e distintas, filtre `NOT registro_invalido AND NOT duplicado_excedente`. A decisão de excluir outliers deve ser justificada por análise, não aplicada silenciosamente.

O DuckDB usa banco e disco temporários locais, com limite de memória configurável. Somente resultados pequenos chegam ao pandas. O tratamento não faz requisições de rede; a instalação inicial das bibliotecas e a montagem do Drive dependem do ambiente Colab.
