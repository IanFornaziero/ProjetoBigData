# Dicionário da Gold ANP

Uma linha da fato = uma observação da Silver, incluindo flags de qualidade. Preços são não aditivos; quantidade_observacoes é aditiva. Percentuais devem ser recalculados, nunca somados.

CNPJ, número da rua e identificadores de origem permanecem texto. PK/FK são lógicas: Parquet/Hive não impõe integridade; o pipeline verifica unicidade e referências.

Chaves de dimensões: BIGINT gerado por xxhash64 com namespace e valores, incluindo nulls; colisões são verificadas. Chaves não são CNPJ, código IBGE nem sequência de cadastro.

O diagrama fornecido foi preservado com dim_revenda (CNPJ/nome), preço de venda na fato e dim_tempo acrescentada. dim_localidade inclui endereço observado: não representa apenas um município. A relação com endereço torna o esquema um floco de neve.

## dim_endereco

| Coluna | Tipo Spark | Descrição |
| --- | --- | --- |
| id_endr | `BIGINT` | Chave substituta do endereço |
| logradouro | `STRING` | Nome da rua |
| num_rua | `STRING` | Número como texto; aceita S/N |
| bairro | `STRING` | Bairro |
| complemento | `STRING` | Complemento |

## dim_localidade

| Coluna | Tipo Spark | Descrição |
| --- | --- | --- |
| id_local | `BIGINT` | Chave da localização no endereço observado |
| regiao | `STRING` | Região calculada a partir da UF |
| estado | `STRING` | Sigla da UF |
| municipio | `STRING` | Nome informado, sem código IBGE |
| fk_endr | `BIGINT` | FK para dim_endereco |

## dim_combustivel

| Coluna | Tipo Spark | Descrição |
| --- | --- | --- |
| id_combustivel | `BIGINT` | Chave do par produto/unidade |
| nome_combustivel | `STRING` | Produto ANP |
| unidade_medida | `STRING` | Unidade; não misturar litro e m³ |

## dim_revenda

| Coluna | Tipo Spark | Descrição |
| --- | --- | --- |
| id_revenda | `BIGINT` | Chave da combinação CNPJ/nome observada |
| CNPJ_revenda | `STRING` | Identificador textual do estabelecimento, preserva zeros |
| nome_revenda | `STRING` | Nome da revenda; não é valor monetário |

## dim_bandeira

| Coluna | Tipo Spark | Descrição |
| --- | --- | --- |
| id_bandeira | `BIGINT` | Chave da bandeira observada na pesquisa |
| nome_bandeira | `STRING` | Bandeira; ausente fica null |

## dim_tempo

| Coluna | Tipo Spark | Descrição |
| --- | --- | --- |
| id_tempo | `BIGINT` | Chave da data, incluindo membro de data desconhecida |
| data | `DATE` | Data da coleta válida |
| ano | `SMALLINT` | Ano civil |
| mes | `TINYINT` | Mês |
| dia | `TINYINT` | Dia do mês |
| semestre | `TINYINT` | Semestre civil |

## fato_preco_combustivel

| Coluna | Tipo Spark | Descrição |
| --- | --- | --- |
| id_preco | `BIGINT` | Chave única dentro do snapshot; não identifica a mesma linha em execuções diferentes |
| preco_compra | `DECIMAL(18,4)` | DECIMAL; ausente quando ANP não informa |
| preco_venda | `DECIMAL(18,4)` | Preço de venda observado; movido da dimensão do desenho |
| data_coleta | `DATE` | Data válida da coleta |
| fk_combustivel | `BIGINT` | FK dim_combustivel |
| fk_local | `BIGINT` | FK dim_localidade |
| fk_revenda | `BIGINT` | FK dim_revenda |
| fk_bandeira | `BIGINT` | FK dim_bandeira |
| fk_tempo | `BIGINT` | FK dim_tempo |
| semestre_origem | `INT` | Semestre do arquivo |
| arquivo_origem | `STRING` | Caminho Bronze original; rastreabilidade |
| registro_invalido | `BOOLEAN` | Regra agregada da Silver |
| duplicado_excedente | `BOOLEAN` | Repetição exata excedente dentro do ano |
| outlier_preco_iqr | `BOOLEAN` | Indicador; não elimina preços extremos |
| quantidade_observacoes | `BIGINT` | Constante 1; medida aditiva |
| elegivel_preco | `BOOLEAN` | Registro válido, não duplicado, preço positivo; outliers mantidos |
| acrescimo_compra_venda_pct | `DOUBLE` | 100*(venda/compra-1) para pares válidos de 2018 até agosto/2020; não é lucro |
| ano_origem | `INT` | Ano do arquivo; partição física |

## agg_precos_uf_ano

| Coluna | Tipo Spark | Descrição |
| --- | --- | --- |
| ano | `SMALLINT` | Ano de agrupamento; origem ou data de coleta conforme a consulta |
| produto | `STRING` | Nome do combustível; mantém separação entre tipos |
| unidade_de_medida | `STRING` | Unidade do preço; não combinar unidades diferentes |
| estado_sigla | `STRING` | UF observada na coleta |
| observacoes | `BIGINT` | Quantidade de observações elegíveis no grupo |
| preco_medio | `DECIMAL(22,8)` | Média aritmética do preço de venda no grupo |
| preco_minimo | `DECIMAL(18,4)` | Menor preço elegível |
| preco_maximo | `DECIMAL(18,4)` | Maior preço elegível |

## agg_precos_mensais

| Coluna | Tipo Spark | Descrição |
| --- | --- | --- |
| competencia | `DATE` | Primeiro dia do mês da coleta |
| produto | `STRING` | Nome do combustível; mantém separação entre tipos |
| unidade_de_medida | `STRING` | Unidade do preço; não combinar unidades diferentes |
| estado_sigla | `STRING` | UF observada na coleta |
| observacoes | `BIGINT` | Quantidade de observações elegíveis no grupo |
| preco_medio | `DECIMAL(22,8)` | Média aritmética do preço de venda no grupo |
| preco_minimo | `DECIMAL(18,4)` | Menor preço elegível |
| preco_maximo | `DECIMAL(18,4)` | Maior preço elegível |

## agg_precos_bandeira

| Coluna | Tipo Spark | Descrição |
| --- | --- | --- |
| ano | `SMALLINT` | Ano de agrupamento; origem ou data de coleta conforme a consulta |
| produto | `STRING` | Nome do combustível; mantém separação entre tipos |
| unidade_de_medida | `STRING` | Unidade do preço; não combinar unidades diferentes |
| estado_sigla | `STRING` | UF observada na coleta |
| bandeira | `STRING` | Bandeira observada; ausência rotulada para análise |
| observacoes | `BIGINT` | Quantidade de observações elegíveis no grupo |
| preco_medio | `DECIMAL(22,8)` | Média aritmética do preço de venda no grupo |
| preco_minimo | `DECIMAL(18,4)` | Menor preço elegível |
| preco_maximo | `DECIMAL(18,4)` | Maior preço elegível |
