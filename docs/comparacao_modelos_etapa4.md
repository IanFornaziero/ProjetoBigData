# Comparação dos modelos — etapa 4.3

O projeto usa a mesma Gold ANP em três representações. A carga de serviço mantém as seis dimensões completas e seleciona fatos de 2018–2025 por `pmod(xxhash64(id_preco),100)=0`. É uma amostra determinística próxima de 1%, sem duplicar registros. Não equivale à Gold completa. Agregações e referências Spark são recalculadas sobre o mesmo recorte dos dois bancos, com no mínimo 30 observações por grupo de preços. CNPJ é texto, datas são datas e preços usam decimal.

| Critério | Spark SQL / HDFS | Supabase / PostgreSQL | MongoDB Atlas |
| --- | --- | --- | --- |
| Modelo | Gold dimensional em Parquet, catálogo Hive; floco de neve do diagrama | Mesmo modelo relacional no esquema `dw`, PK/FK e índices | Documento por observação com tempo, local/endereço, combustível, revenda e bandeira embutidos; dimensões completas também mantidas para auditoria |
| Linguagem | Spark SQL | SQL PostgreSQL; quartis com `percentile_cont` e datas com intervalo | Pipelines de agregação e operadores de janela |
| Consultas | Dez SQL de referência executados no recorte | Dez consultas portadas; validação contra Spark; EXPLAIN ANALYZE das consultas 03/05/10 | Seis nativas (03/04/05/06/07/10); 01/02/08/09 são resultados materializados Spark, explicitamente identificados |
| Facilidade | SQL com joins e janelas, adequado ao processamento da Gold | Próximo de Spark SQL, com ajustes de dialeto; integridade referencial explícita | Leitura simples do documento embutido; pipelines de janela e cálculo exigem mais operadores; materializações não são reimplementações nativas |
| Índices/organização | Parquet, partições e planejamento Spark | PK, FK e índices por data/ano, local/UF e agregados | `_id` único, índices compostos por ano/UF/produto e agregados |
| Atualização | Snapshots independentes no HDFS | Carga COPY em transação; recusa schema dw já ocupado | Banco por pacote; recusa banco existente, preserva tentativa parcial em falha |
| Acesso ao painel | Não exige exposição direta do HDFS | Login dedicado com SELECT e RLS; não usar conexão de carga no painel | Segundo usuário Atlas readOnly, separado do usuário de carga |
| Limitações | Cluster local usa a mesma máquina física; custo de jobs e shuffles; não é teste de servidores independentes | Banco de serviço recebe recorte; índices ocupam espaço; rede faz parte do tempo cliente | Desnormalização duplica atributos e ocupa espaço; decimais usam Decimal128; quatro respostas são materializadas |

## O que é embutido e por quê

O documento da fato guarda o contexto observado na coleta: tempo, local/endereço, combustível, revenda e bandeira. Isso evita joins para consultas de preço e preserva a bandeira/local daquele registro, em vez de substituir pelo cadastro atual do posto. Os identificadores originais da Gold permanecem para rastreabilidade. As coleções de dimensões completas atendem à auditoria; as consultas nativas principais leem os atributos embutidos. Não há segunda fonte ou código IBGE acrescentado.

## Tamanho e tempo medidos

As medições reais da carga ficam em `reports/parte2/servico/ID/resumo.json`: PostgreSQL `database_bytes` inclui o banco, e `dw_bytes` inclui tabelas/índices do esquema; MongoDB registra `data_bytes`, `storage_bytes` e `index_bytes`. O limite operacional desta carga é 400.000.000 bytes. Esses tamanhos não são equivalentes ao Parquet comprimido: Mongo duplica atributos, PostgreSQL mantém índices e HDFS possui replicação física adicional. Compare bytes lógicos de Parquet, bytes de tabelas/índices e armazenamento Mongo separadamente.

Os campos `postgres_carga_s` e `mongo_carga_s` incluem carga, índices e validação; não são tempos puros de INSERT. `postgres_ping_s` e `mongo_ping_s` medem consulta trivial separadamente. `postgres_consultas.json` e `mongo_consultas.json` registram consultas individuais, sem alegar um benchmark controlado de cinco repetições. A exportação Spark tem relatório próprio em `reports/parte2/exportacao_servico/ID/`; inclui processamento e cópia do pacote ao computador. A comparação estatística de desempenho fica para a etapa de benchmarks.

O monitor da publicação mede CPU do processo cliente e RAM RSS no computador; não mede CPU/RAM dos servidores Supabase/Atlas. Na exportação Spark, o monitor mede os cinco contêineres Docker. Nenhum valor remoto de CPU é inferido a partir do cliente. Falhas e indisponibilidades são resultados válidos, registrados sem imprimir credenciais.

## Validação e conclusões possíveis

As dez respostas PostgreSQL e as seis nativas Mongo são comparadas às referências Spark do mesmo pacote, com tolerância numérica 1e-7. Não compare uma amostra de serviço com agregações da Gold completa. A validação permite confirmar resultados equivalentes; não demonstra que uma tecnologia é sempre mais rápida. Conclusões sobre latência precisam de medições repetidas no mesmo recorte, região e período do dia.

Os estados e números de uma execução devem ser copiados de seus relatórios: este documento não preenche tempos, tamanhos ou sucesso com valores inventados. Permissões readOnly do Atlas são configuradas no painel do provedor e precisam ser testadas com a URI específica do leitor antes de publicar o painel.

Referências: [conexões Supabase](https://supabase.com/docs/guides/database/connecting-to-postgres), [acesso por IP Atlas](https://www.mongodb.com/docs/atlas/security/add-ip-address-to-list/), [conexões PyMongo](https://www.mongodb.com/docs/languages/python/pymongo-driver/current/connect/connection-targets/).

## Medições da publicação registrada

Fonte: `reports/parte2/servico/20261203T135337662088Z/resumo.json`, com [cópia compacta das métricas versionada](../benchmarks/evidencias/servico/20261203T135337662088Z/resumo.json). Status global: **concluido**. Os tempos abaixo não são um benchmark controlado de consultas.

| Medida | Supabase/PostgreSQL | MongoDB Atlas |
| --- | --- | --- |
| Tempo da fase (carga/índices/validação) | 32,62 s | 1071,12 s |
| Tamanho | dw: 38,31 MB; banco: 49,74 MB | dados: 112,79 MB; armazenamento: 41,35 MB; índices: 12,24 MB |
| Consultas verificadas | 10 SQL | 6 nativas e quatro materializadas Spark |

Recorte: 2018–2025, módulo 100, **70.488 fatos**; seis dimensões completas.

Modelo dimensional do recorte em Parquet: **4,93 MB** (dimensões/fato/agregados, exclui cópia documental auxiliar; cópia exportada com compressão padrão Spark). Não é o tamanho da Gold completa nem inclui réplicas HDFS.

Banco Atlas: `dw_anp_20261203t135337662088z`. Use esse nome ao configurar o usuário readOnly.
