# Dicionário de dados — bronze ANP

Fonte: [metadados oficiais da ANP](https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/arquivos/shpc/metadados-serie-historica-precos-combustiveis-1.pdf), consultados em 13/11/2026. O coletor também salva uma cópia do PDF disponível na página durante a execução.

Todos os campos originais são gravados como **string UTF-8 no Parquet**, mantendo os nomes do cabeçalho de cada CSV. O tipo esperado e o domínio abaixo são documentação para análises futuras, **não regras aplicadas nesta coleta**. Colunas novas permanecem com seus nomes; colunas ausentes não são criadas nem harmonizadas entre arquivos.

| Coluna original | Tipo esperado no domínio | Descrição | Domínio esperado, sem validação na bronze |
| --- | --- | --- | --- |
| Regiao - Sigla | Texto categórico | Região da revenda | N, NE, CO, SE, S |
| Estado - Sigla | Texto categórico | Unidade federativa da revenda | As 27 siglas de UF |
| Municipio | Texto | Município pesquisado | Nome informado pela ANP; não é código IBGE |
| Revenda | Texto | Nome da revenda pesquisada | Texto livre |
| CNPJ da Revenda | Identificador textual | CNPJ da revenda | Identificador de CNPJ; preservar pontuação e zeros |
| Nome da Rua | Texto | Logradouro da revenda | Texto livre |
| Numero Rua | Texto | Número do endereço | Pode conter números e expressões como S/N |
| Complemento | Texto | Complemento do endereço | Texto livre ou vazio |
| Bairro | Texto | Bairro da revenda | Texto livre ou vazio |
| Cep | Identificador textual | CEP do endereço | Identificador postal; preservar zeros e pontuação |
| Produto | Texto categórico | Combustível automotivo pesquisado | Gasolina C, etanol hidratado, diesel B e GNV, com as variantes e grafias originais |
| Data da Coleta | Data | Data de observação do preço | Usualmente DD/MM/AAAA; mantida como texto mesmo quando inválida |
| Valor de Venda | Decimal | Preço praticado ao consumidor | Valor monetário na unidade informada; vírgula decimal preservada |
| Valor de Compra | Decimal | Preço de distribuição para a revenda | Segundo a documentação ANP, série disponível até agosto/2020; vazios posteriores são mantidos |
| Unidade de Medida | Texto categórico | Unidade usada no preço | Unidade por litro ou m³, conforme produto e grafia original |
| Bandeira | Texto categórico | Marca comercial exibida pela revenda | Nome informado; inclui revendas de bandeira branca |

Os domínios descrevem o esperado, não uma lista exaustiva de valores realmente observados. O manifesto registra o cabeçalho efetivamente encontrado em cada arquivo.

## Campos técnicos adicionados ao Parquet

| Coluna | Tipo Parquet | Descrição e domínio |
| --- | --- | --- |
| _bronze_registro | int64 | Posição do registro lógico após o cabeçalho, começando em 1. Não é número de linha física: campos podem ter quebras de linha entre aspas. |
| _bronze_campos_excedentes | list<string> | Campos além do cabeçalho, na ordem original. Lista vazia quando não há excedentes. |
| _bronze_erro_estrutura | string | Vazio quando a quantidade de campos confere; caso contrário, registra quantos eram esperados e recebidos. Não marca erros de conteúdo. |

Uma célula vazia no CSV é a string `""`. Um campo que **não existe** em um registro curto é `null`, acompanhado pela anotação de estrutura. Uma linha em branco também é mantida como registro irregular. Isso permite distinguir ausência estrutural de célula vazia, sem imputação. Literais `NA`, `N/A`, `NULL`, espaços, zeros à esquerda, datas inválidas, preços negativos e duplicados são mantidos.

Os bytes do CSV/ZIP original são a referência para aspas, separadores, codificação e quebras de linha: Parquet preserva os valores lidos, não a representação byte a byte do CSV. Erros de aspas que impeçam reconhecer os registros interrompem o arquivo; o bruto continua salvo e o manifesto registra a falha.

URL, data de download UTC, grupo, ano/semestre declarados no catálogo, membro do ZIP e hashes SHA-256 ficam no manifesto JSON e no rodapé de cada Parquet, na chave `anp_proveniencia`.
