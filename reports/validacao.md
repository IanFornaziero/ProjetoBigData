# Validação da coleta

Verificação realizada em 13/11/2026, em ambiente Python isolado no Windows. A coleta completa de 2021–2025 **não foi executada** nesta validação. O download dos cinco anos fica para a execução do notebook no Colab.

## Arquivos oficiais reais

A descoberta na página oficial encontrou inicialmente 20 recursos semestrais entre automotivos e GLP. Após o ajuste de escopo, o coletor seleciona apenas os 10 recursos de combustíveis automotivos, excluindo os de GLP. Dentro do recorte atual, foi baixado e convertido integralmente o seguinte arquivo:

| Recurso | Formato recebido | Registros | CSV descompactado, bytes | Parquet, bytes |
| --- | --- | ---: | ---: | ---: |
| Combustíveis automotivos, 2º semestre/2025 | ZIP com um CSV | 384.208 | 63.739.783 | 9.893.229 |

Para esse arquivo, todos os campos de todos os 384.208 registros foram comparados entre o CSV original e o Parquet, preservando valores e ordem. As contagens também conferiram nas três leituras do benchmark. O arquivo foi identificado como UTF-8 e não apresentou registros com quantidade irregular de campos. Os testes sintéticos abaixo cobrem esses casos de erro.

Fonte: [ZIP de automotivos](https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/arquivos/shpc/dsas/ca/ca-2025-02.zip).

Hash do CSV de automotivos validado:

```text
Automotivos: 206cc66333ebacb3e33b3f6294a5aaeb3415f1579d35f7f28e25351826ae7745
```

Os arquivos grandes do teste ficaram em `.validation/`, ignorada pelo Git. Estes números descrevem somente o teste, não o volume dos cinco anos nem o desempenho no Colab/Drive.

## Testes automatizados offline

Os nove testes de `tests/test_coleta.py` passaram, cobrindo:

- descoberta por rótulo com nomes irregulares e rejeição de períodos ausentes;
- exclusão dos links mensais na descoberta dos semestrais;
- exclusão de GLP mesmo quando seus links estão presentes na página;
- preservação de zeros à esquerda, preços negativos, datas inválidas, `NA`, espaços, vazios e duplicados;
- linhas curtas, excedentes, em branco e campos com quebras de linha entre aspas;
- UTF-8 com BOM e Latin-1;
- falha por aspas ilegíveis, preservação do bruto e da saída anterior;
- ZIP com múltiplos CSVs e nomes que tentam sair da pasta de extração;
- reutilização de downloads e conversões, com detecção de arquivos locais corrompidos;
- registro de falhas sem impedir a tentativa dos demais recursos;
- recuperação de `ChunkedEncodingError` durante o recebimento, reiniciando o arquivo sem concatenar o parcial;
- esgotamento de seis tentativas com espera progressiva, sem publicar arquivo ou recibo incompleto;
- leitura CSV × Parquet e igualdade das contagens.

Com as dependências de `requirements.txt` disponíveis, a verificação é:

```text
python -m unittest discover -s tests -v
```

## Notebook

O arquivo foi validado com `nbformat`, todas as células Python foram compiladas e o código embarcado foi comparado ao script em `src/coleta.py`. As células foram executadas até a leitura final do dataset, usando rede simulada e destino temporário na validação local. Instalação via `%pip`, montagem do Google Drive e renderização do Colab dependem do ambiente do usuário e não foram executadas aqui.

Para atualizar o notebook depois de editar o script ou o dicionário:

```text
python tools/gerar_notebook.py
```

## Análise exploratória — 15/11/2026

O script `src/analise.py` foi executado sobre os 384.208 registros reais de automotivos já usados na validação. Gerou as oito tabelas de diagnóstico/cobertura/ranking. O notebook `02_analise_anp_colab.ipynb` foi validado com nbformat, comparado ao script embarcado e suas células Python foram executadas até o fim com esse mesmo Parquet. A montagem do Drive e a instalação via `%pip` não foram executadas localmente.

Três testes específicos passaram, cobrindo contagens e percentuais por ano, duplicação entre arquivos, distinção de nulos/vazios/marcadores, datas inválidas/futuras, preços inválidos, UFs inválidas, média sem duplicação, empate no ranking, limite mínimo de observações e rejeição de manifesto incompleto. O teste também conferiu que os bytes dos Parquets originais permaneceram iguais. Somados aos nove testes de coleta, os 12 testes passaram.

A análise completa de 2018–2025 depende dos arquivos no Drive do usuário e não foi executada aqui. Para atualizar o notebook de análise após editar o script ou sua metodologia:

```text
python tools/gerar_notebook_analise.py
```

## Tratamento / silver — 15/11/2026

O tratamento foi executado sobre os 384.208 registros reais de automotivos, integrado ao cadastro oficial IBGE baixado na validação (5.571 municípios). Conservou todas as linhas e encontrou correspondência municipal para todos os registros desse arquivo. Essa verificação não garante correspondência para todos os anos do recorte completo, que depende da execução no Drive.

Dois novos testes verificaram CNPJ/CEP como VARCHAR com zeros preservados, DATE e DECIMAL(18,4), nulos/flags para datas e preços inválidos, duplicados, ambiguidade na junção municipal, conservação de linhas e bytes da bronze e outlier IQR marcado sem substituir seu valor. Os 14 testes do projeto passaram. Os três notebooks foram validados com nbformat e os scripts embarcados conferidos. A raiz dos notebooks foi atualizada para `/content/drive/MyDrive/Projeto_BigData`.

### Correção da dependência de disponibilidade da API IBGE

O notebook passou a incluir o snapshot oficial já validado, com hash e recibo, ativado por `USAR_SNAPSHOT_INCLUIDO=True`. A consulta de rede é opcional. Foram adicionados testes de cache nacional sem rede, mudança de endpoint após timeout, leitura de hierarquia municipal nula e falha explícita quando nenhum endpoint é utilizável. Os 18 testes passaram. Os notebooks foram regenerados e validados. As células Python do tratamento foram executadas sobre os 384.208 registros reais com a rede bloqueada pelo teste, usando o snapshot incluído. A montagem do Drive e a instalação via pip continuam dependendo do ambiente Colab.

### Escopo atual: somente ANP

A integração IBGE foi retirada a pedido do usuário. O script e o notebook atuais não incluem endpoints, snapshot, parâmetros, campos ou relatórios de integração municipal. O tratamento continua gerando a silver, o log de decisões e os tipos. Os testes de integração descontinuada foram removidos; os 14 testes atuais passaram, incluindo tratamento sem rede, conservação da bronze, tipos e outliers. As seções anteriores registram validações de versões anteriores.

## Visualizações e gold — 15/11/2026

Foram adicionados script, notebook autocontido, malha estadual simplificada oficial e metodologia para os dez itens aprovados. As métricas/colunas são persistidas em Parquet, além dos gráficos HTML/JSON. Os dois novos testes verificaram peso igual por UF apesar de quantidades diferentes, aumento desde o ano-base, diferença etanol/gasolina com denominador gasolina, ausência de painel completo, ausência de taxa em anos não consecutivos, acréscimo de compra com corte em agosto/2020, preservação da silver e saídas persistentes. Os 16 testes passaram.

O notebook foi validado e suas células executadas sobre os 384.208 registros reais do arquivo de teste de 2025, com requisições de rede bloqueadas e exibição visual substituída por inspeção das figuras Plotly. Esse arquivo isolado não permite calcular séries completas 2018–2025 nem o acréscimo de compra: nesses casos, os gráficos exibiram corretamente ausência de dados. Fórmulas temporais foram verificadas nos testes sintéticos. A renderização em navegador/Colab e a série completa do Drive não foram executadas aqui.

### Redução de I/O e controle de execução

A gold passou a ser calculada em disco local, com cópia única da silver, materialização das colunas analíticas, uma thread SQL, escrita sequencial por ano e publicação final no destino. O notebook usa um processo separado para a execução pesada, com log e sinal de atividade. Testes de interrupção verificam término normal, término forçado e cancelamento de um processo Python real.

As células do notebook foram executadas novamente, incluindo o processo separado, com os 384.208 registros reais. As tabelas e gráficos foram publicados em caminhos válidos fora do diretório temporário, e as fórmulas continuaram passando nos testes. Essa validação foi local; não reproduz a latência do Drive do usuário nem garante um tempo de execução para a série completa no Colab.

Os 19 testes atuais passaram, incluindo os três cenários de encerramento adicionados. O notebook atualizado foi validado com nbformat, seu script embarcado foi comparado à fonte e todas as células Python foram compiladas.

### Exportação de ausências pandas para JSON

Foi adicionada normalização recursiva das figuras antes da exportação HTML/JSON para impedir `NAType` em `customdata`. O teste usa contagem nullable Int64, mês sem dados, NaN, pd.NA e eixo de datas, e confere a exportação com `json` e `orjson` (instalado no ambiente de validação). As ausências permanecem null e os valores da tabela de origem não são modificados. Os testes das visualizações passaram também com `orjson` selecionado automaticamente pelo Plotly.

## Parte 2 / etapa 1 — 26/11/2026

O PDF foi lido e a execução escolhida pelo autor é Docker Compose. Foram confirmados ao vivo os 44 links oficiais automotivos de 2004–2025 e o cabeçalho do primeiro arquivo, sem baixar toda a série nesta máquina. O Compose foi validado com `docker compose config --quiet`; os scripts Python foram compilados e o notebook novo validado/sincronizado com a fonte.

Quatro testes novos passaram: contagem de registros com erros e vazios sem modificar os originais; retomada e meta insuficiente sem alterar o ponteiro da Parte 1; operações HDFS simuladas com originais, manifesto, replicação e fsck; rejeição de destino inadequado e manifesto incompleto. O total de 24 testes passou. Após refinar a contagem para excluir registros totalmente vazios da meta, os quatro testes da etapa foram repetidos e passaram.

O daemon Docker não estava em execução nesta sessão, portanto build das imagens, subida dos serviços, Spark/YARN e ingestão HDFS reais não foram executados nem declarados aprovados. As chamadas HDFS nos testes são simuladas. A coleta histórica completa não foi executada; não há contagem observada que comprove 50 milhões. O notebook e a CLI deixam esse requisito explícito e pendente quando o volume é insuficiente. As chaves de Supabase/MongoDB não foram acessadas.

### Mudança para cluster gerenciado

O autor descartou uso do hardware local. O caminho principal passou a Google Cloud Dataproc clássico, controlado pelo Colab, com originais e evidências persistentes no Cloud Storage. Docker ficou fora desse fluxo. Foram acrescentados controlador, job remoto, preparação pelo Cloud Shell, notebook de orquestração e documentação de cadastro, custos e encerramento.

O usuário informou não possuir créditos/faturamento. Portanto nenhuma autenticação em sua conta, habilitação de APIs, criação de IAM/rede/bucket/VMs ou job em nuvem foi executada. A configuração foi aceita offline pelo tipo Cluster do SDK real google-cloud-dataproc 5.32.0. Três testes novos passaram: configuração com dois workers/IPs internos/TTL; bloqueio de criação antes da ação explícita; rejeição de placeholders. O total de 27 testes passou. Os notebooks foram validados e suas células Python compiladas; isso não valida permissões, cotas ou funcionamento real do provedor.

### Alternativa Docker com menos memória — 27/11/2026

Adicionado override `docker-compose.leve.yml`: limites somados de 5632 MiB (5,5 GiB), indicação inicial de VM WSL com teto de 7 GB, dois workers HDFS/YARN e um executor Spark de 512 MiB com 384 MiB de overhead. O ApplicationMaster usa 256+384 MiB; as requisições são arredondadas pela unidade YARN de 256 MiB. Cada worker oferece 1024 MiB ao YARN. A auditoria passa a registrar os valores configurados por ambiente, mantendo os defaults originais fora do modo leve.

O Compose mesclado foi validado e conferido quanto à soma de memória, preservação do volume `/workspace`, montagem somente leitura do arquivo Spark e variáveis de ambiente. O entrypoint foi executado com `execvp` simulado e diretório temporário: os XMLs gerados foram conferidos nos modos original e leve. Os dois scripts Python foram compilados, e os 27 testes existentes passaram novamente. O README documenta ajuste WSL, subida, teste YARN, importação dos originais do Colab e encerramento preservando volumes.

O daemon Docker continua indisponível nesta sessão. Portanto não houve build/subida do cluster nem medição de consumo ou teste Spark/YARN real. O teto recomendado é ponto de partida a validar, não garantia de que toda transformação futura caberá nessa memória. Não foram alteradas configurações WSL do usuário, iniciados serviços nem criados recursos pagos.

### Contagem de CSV com aspas irregulares

Corrigida a interrupção por `';' expected after '"'` na contagem da Parte 2. A leitura tenta modo estrito e recupera apenas esse caso usando as linhas físicas consumidas pelo registro, sem reescrever o arquivo. Erros de EOF com aspas abertas e recuperação ambígua continuam bloqueando uma contagem declarada confiável. Diagnósticos limitados a dez amostras de linhas físicas são publicados no manifesto/cache; contagens antigas estritas válidas continuam reutilizáveis por hash. A versão nova de contagem é 3.

Os seis testes de ingestão passaram, incluindo recuperação de aspas seguida de registros normais, campos multilinha válidos, preservação byte a byte e rejeição de aspas abertas até EOF. O script foi compilado e o notebook regenerado, validado com nbformat e conferido contra a fonte embarcada. O arquivo real completo de 2014/1 não foi baixado nem validado nesta correção; a reprodução usa amostras sintéticas com a mesma exceção. README atualizado com procedimento para substituir o código no Colab sem apagar dados.

## Parte 2 / etapa 2 — 30/11/2026

Implementado pipeline PySpark sobre YARN com StructType explícito, leitura comparativa inferida, harmonização de schemas, tipos/ausências/flags/duplicados/outliers da Parte 1, SQL, janela, escrita Parquet particionada por ano/UF e validações. Sem segunda fonte por decisão do autor. A exclusão de ca-2014-01 é explícita: o manifesto real contém cabeçalho ZIP, e a contagem antiga desse semestre não é confiável. Demais arquivos somam 24.347.881 registros conforme o manifesto; a meta de 50 milhões permanece não atendida. A Bronze e suas evidências anteriores não foram alteradas.

O Docker estava ativo e foi acessado com execução autorizada fora do sandbox. Foram realizados dois testes pequenos sobre Spark 3.5.7/YARN em caminhos HDFS exclusivos `/datalake/testes/`, sem reprocessar o histórico real nem inserir exemplos na Bronze. O primeiro usou 34 linhas; o segundo usou 35 e conferiu contagem, duplicado excedente, data inválida, preço negativo, outlier IQR e tipos STRING de CNPJ/CEP e DECIMAL(18,4) dos preços. Ambos terminaram com sucesso, geraram Parquet, plano, schema, métricas, event log e marcador de conclusão. O segundo registrou 63 tentativas de tarefas; os valores são do teste sintético, não da base real. Evidências locais em `.validation/silver_smoke_20261130T195145` e `.validation/silver_smoke_20261130T195511`.

Uma exceção intencional em processo de oito segundos no client validou o monitor externo: status falha, código não zero, log, amostras e relatório de desempenho foram preservados em `.validation/monitor_falha_20261130T195458`. Falhas de OOM e queda total do Docker/host não foram provocadas; não se garante finalização de relatório quando o próprio monitor é morto à força. Campos desconhecidos ficam nulos. As execuções de validação estão identificadas como testes em `benchmarks/resultados.csv` e não devem ser misturadas com resultados da série histórica.

O monitor agrega CPU/RAM dos cinco serviços por instante, mantém valores por contêiner, calcula média ponderada e máximo amostrado, registra erros de amostragem, timeout/código de saída e tarefas/shuffle do event log. Não mede CPU/RAM do Windows nem substitui benchmarks controlados entre tecnologias. Os tempos de inferência são repetidos e forçados com ações que acessam todos os campos, com aquecimento separado e ordem alternada; cache de SO/HDFS não é limpo.

Os 31 testes locais passaram. Notebook local validado com nbformat e células compiladas; scripts compilados. O tratamento adicional para excluir registros totalmente vazios da leitura explícita, coerente com o inventário, foi compilado após o teste integrado. A execução completa, cinco repetições na série real, análise/capturas da Spark UI e comparação com a Silver da Parte 1 ainda dependem de execução e disponibilidade dos dados. Sem o caminho da Parte 1, a comparação é registrada como pendente, não como aprovada. README e notebook incluem comandos para teste de 2025, série completa, diagnóstico e localização dos relatórios.

### Correção de leitura ZIP na Silver

A execução real `20261130T201033374118Z` falhou antes da leitura: a primeira versão do job rejeitava a extensão ZIP. O manifesto confirma que ambos os semestres de 2025 são ZIPs válidos; oito recursos da ingestão possuem extensão ZIP. Corrigida essa limitação com preparação de CSVs em HDFS temporário por execução. A Bronze não é alterada. O ZIP original e os CSVs são conferidos por SHA-256; a leitura zipfile verifica CRC; somente membros CSV inventariados são aceitos. Múltiplos CSVs são suportados e nomes internos não são usados como caminhos locais. `arquivo_origem` permanece no original Bronze; `fontes_leitura.json` registra o mapeamento. A limpeza no finally fica restrita à área temporária da própria execução.

Os 33 testes locais passaram, incluindo dois novos de extração/hashes/membros e preservação do original. Teste integrado `silver_zip_smoke_20261130T202102` passou no Spark 3.5.7/YARN, com ZIP de dois CSVs, 35 registros não vazios, um CSV só com cabeçalho e um registro composto de espaços. Conferiu leitura explícita e inferida com a mesma contagem, gravação Silver, tipos de CNPJ/CEP/preços, duplicado, data inválida, preço negativo e outlier. Gerou relatórios de desempenho, plano, event log, marcador e resumo de sucesso com limpeza temporária. Evidências em `.validation/silver_zip_smoke_20261130T202102`; identificado como teste em `benchmarks/resultados.csv`. O histórico real de 2025 não foi reprocessado automaticamente nesta correção; o usuário pode repetir o mesmo comando, sem reconstruir a imagem ou refazer a Bronze. README atualizado.

## Parte 2 / etapa 3 — 01/12/2026

Lido o diagrama JPEG do autor e implementadas as tabelas dim_combustivel, dim_localidade, dim_endereco, dim_revenda, dim_bandeira e fato_preco_combustivel. Após esclarecimento do autor, dim_revenda foi mantida com CNPJ/nome; preço de venda foi colocado na fato e dim_tempo/fk_tempo acrescentados. A relação endereço/localidade do desenho foi mantida e documentada como floco de neve, adaptação da estrela pedida no PDF. O diagrama no relatório do autor não foi editado por ferramenta.

Gerados pipeline Gold, controlador monitorado, notebook local, dicionário com tipos reais e dez consultas baseadas nas visualizações da Parte 1. A Gold preserva todas as observações e flags para medir qualidade/cobertura e usa view de elegíveis para preços; materializa três agregações. Chaves substitutas BIGINT são verificadas quanto a colisões/PK/FK, e contagens são comparadas à Silver. Catálogo Hive/Spark persiste em Derby no diretório warehouse/metastore_db; dados Parquet no HDFS. Não são impostas constraints físicas de banco relacional nem há SCD completo.

Teste real sobre Spark 3.5.7/YARN com snapshot sintético já existente de 35 observações concluiu dimensões/fato, três agregações, dez consultas, registro de tabelas/views, plano, dicionário e marcador. A validação encontrou zero FKs órfãs e 35 linhas na fato. O CSV de qualidade confirmou 35 entradas, 34 válidas e 33 aptas; a média da consulta por UF usa 33 observações elegíveis, incluindo o outlier. O teste está em `.validation/gold_smoke_20261201T183056` e foi identificado como sintético em benchmarks/resultados.csv.

Uma nova sessão JVM Spark, de leitura local dentro do client, reabriu o catálogo persistente e confirmou 22 objetos (20 tabelas e duas views), 35 fatos e 33 elegíveis. Não reutilizou a sessão JVM do pipeline. Essa leitura também foi monitorada e registrada separadamente como teste, com evidências em `.validation/catalogo_reaberto_20261201T183440`. Não deve ser tratada como benchmark YARN da série real.

Os 34 testes locais passaram. Scripts compilados, notebook validado com nbformat e células compiladas. O dicionário warehouse/dicionario_gold.md foi gerado com o schema real do teste e descrições de medidas; o pipeline gera outro dicionário por execução. A Silver real disponível nesta sessão contém apenas 2025 (804.617 linhas); não foi processada automaticamente na Gold. Respostas históricas 2018–2025 e compra/venda 2018–agosto/2020 exigem Silver com esse recorte. Consultas sem dados são explicitadas e o resumo registra anos ausentes. Relatórios de desempenho incluem sucesso/falha pelo monitor externo existente; a base real completa não teve seu desempenho medido nesta entrega.

## Correção de charset da Silver completa — 02/12/2026

Inspecionada a execução real `reports/parte2/silver/20261202T081204360320Z`: falha em leitura de ca-2021-02 por `java.nio.charset.UnsupportedCharsetException: latin-1`. É o único recurso incluído com esse codec no manifesto. O alias Python era repassado diretamente à JVM; corrigido para o nome Java equivalente `ISO-8859-1`, sem transcodificar bytes, baixar novamente ou editar Bronze/manifesto. UTF-8/UTF-8-SIG e Windows-1252 também têm mapeamento explícito. Todos os charsets agora são checados na JVM antes de preparar ZIPs; `codificacoes.json` registra a tradução e o log identifica recurso/charset/repetição.

A tentativa histórica falhou no benchmark, antes da escrita da Silver, com retorno 1; o resumo informou remoção dos temporários concluída. O monitor registrou 773,05 s, CPU agregada média 134,52% e máxima 312,87%, RAM média 2,80 GiB e máxima amostrada 3,42 GiB, com 190 amostras e sem falhas de amostragem. A exceção observada não é timeout ou falta de memória. O relatório histórico foi preservado como falha.

Os 35 testes locais passaram, incluindo normalização dos aliases Latin-1, UTF-8-SIG e Windows-1252 e rejeição de codec inexistente. Scripts compilados. O histórico completo não foi reexecutado automaticamente nesta correção.

O teste integrado `.validation/silver_latin1_smoke_20261202T083234` concluiu no Spark 3.5.7/YARN: ZIP com dois CSVs em Latin-1, 35 registros não vazios e uma linha de espaços, leitura explícita e inferida, limpeza e escrita Silver. Conferiu registro do charset `ISO-8859-1`, contagens, flags e tipos. Após a escrita, baixou os pequenos Parquets de teste e usou ParquetFile/Arrow para confirmar literalmente `SÃO PAULO`, preservando o acento. Monitoramento e relatório foram salvos; nenhum dado sintético foi incluído na Bronze ou no snapshot real.

### Diagnóstico de encerramento por timeout — 02/12/2026

A tentativa real `20261202T083706495839Z` foi interrompida pelo comando timeout, código 124, ao atingir 1800 s. O monitor totalizou 1810,90 s com 436 amostras, sem falhas de amostragem; RAM máxima amostrada 3,80 GiB, CPU agregada média 125,76% e máxima 393,88%. O log confirma encerramento do Spark quando começava o ano 2006; validacao.json contém 2004 (1.196.848 linhas) e 2005 (1.654.542). O benchmark de leitura já havia concluído: uma repetição válida por modo, com medianas 154,50 s explícita e 249,68 s inferida. Não houve uma nova exceção de charset no ponto da interrupção.

O log `Successfully stopped SparkContext` é desligamento, não conclusão da Silver. O resumo Python ficou em iniciado por encerramento externo. Os artefatos históricos foram preservados. O monitor foi corrigido para classificar código 124 como timeout com motivo; código 137 permanece falha, sem assumir timeout/OOM sem evidências. Três testes de monitor passaram. Uma espera intencional limitada a três segundos no client gerou retorno 124 e foi classificada como timeout com relatório de desempenho, validando o fluxo real do comando externo. Evidência em `.validation/monitor_timeout_20261202T091410`, sem executar Spark ou alterar a Bronze/Silver.

README atualizado com interpretação dos logs, preservação da tentativa de 30 minutos, proibição de consumo do snapshot parcial na Gold e comando opcional com maior orçamento (até quatro horas) para geração da camada. O processamento completo não foi iniciado automaticamente, nem foram alterados limites de RAM ou apagados os arquivos parciais. O pipeline ainda não retoma automaticamente anos parcialmente concluídos.

## Parte 2 / etapa 4 — 03/12/2026

O autor autorizou a etapa de publicação e forneceu URIs de PostgreSQL e Atlas no arquivo de exemplo. Os valores foram preservados em `.env` ignorado e o exemplo foi restaurado com placeholders, sem exibir credenciais. Foram instalados psycopg 3.3.9, pymongo 4.20.2, python-dotenv 1.2.4, sqlglot 30.37.0 e psutil 7.2.2 no ambiente virtual. Conexões reais SELECT 1/ping concluíram sem escrita inicial. Não foram criados serviços pagos nem alteradas cotas/planos.

A Gold real já estava concluída com 24.347.881 fatos. Exportado no Spark/YARN o pacote `20261203T134706243100Z`: 70.488 observações de 2018–2025 por pmod(xxhash64(id_preco),100)=0, seis dimensões completas, três agregações recalculadas no recorte, documentos embutidos e dez referências Spark. O pacote possui aproximadamente 7,82 MiB de Parquets incluindo a representação documental auxiliar; o dimensional sem essa cópia ocupa 4,93 MB decimais. Os metadados de tipos das referências foram completados localmente para este primeiro pacote, pois o job já estava em execução quando se acrescentou a exportação explícita de schemas; o código atual gera o arquivo automaticamente. Os tipos numéricos/datas dessas referências foram conferidos pela validação real contra ambos os bancos.

Uma primeira tentativa de carga encontrou metadado de referência ausente, reverteu toda a transação PostgreSQL e não iniciou carga Mongo. A falha está em `reports/parte2/servico/20261203T135226453924Z`; foi acrescentada verificação de arquivos antes de abrir a carga. A tentativa seguinte `20261203T135337662088Z` concluiu e está registrada junto às falhas no CSV central de benchmarks. Esses registros representam carga/validação, não cinco repetições controladas de consultas.

PostgreSQL: schema dw com PK/FK/índices/RLS, seis dimensões, fato e três agregações. COPY e validação em transação, dez SQL portados e comparados ao Spark com tolerância 1e-7; EXPLAIN ANALYZE/BUFFERS das consultas 03/05/10. Fase completa: 32,62 s; dw com índices: 38.305.792 bytes; banco total: 49.739.443 bytes. Criado login anp_painel com senha aleatória preservada somente no .env e grupo SELECT; nova conexão testou 70.488 linhas visíveis e ausência de privilégio INSERT. Nenhum segredo foi salvo nos relatórios ou na saída das ferramentas.

Atlas: banco `dw_anp_20261203t135337662088z`, dimensões completas/fato para auditoria, coleção fatos com tempo/local/endereço/combustível/revenda/bandeira embutidos, índices compostos e três agregados. Seis pipelines nativos (03/04/05/06/07/10) produziram respectivamente 61/518/8/16/8/8 linhas, todas comparadas à referência Spark do mesmo pacote. As consultas 01/02/08/09 são materializações Spark, não foram declaradas nativas; seus dados foram lidos novamente e conferidos. Plano explain executionStats foi preservado. Fase completa: 1071,12 s; dataSize 112.785.823 bytes, storageSize 41.353.216 bytes e indexSize 12.238.848 bytes, abaixo do orçamento de 400 milhões. Os tempos incluem carga, índices e validação e refletem implementações e modelos diferentes, sem inferir superioridade geral de um banco.

O monitor da publicação registrou 1109,49 s totais, CPU do processo cliente média 1,31%/máxima 43,2% e RSS máxima amostrada 114.814.976 bytes. Não mede CPU/RAM remota. Exportação Spark usou o monitor de contêineres. Event log explícito foi acrescentado ao código de exportação para próximas execuções; não se inventaram tarefas/shuffle para a primeira exportação sem esse log.

Os 38 testes locais passaram, incluindo portabilidade das dez consultas e comparação de números/decimais/ordem. Scripts compilados e notebook Parte2_04_bancos_local validado com nbformat e células compiladas. README e documento docs/comparacao_modelos_etapa4.md atualizados com resultados reais. A criação do usuário readOnly no Atlas depende do painel/API de administração; o autor informou que o criará. MONGODB_READONLY_URI ainda não estava disponível ao encerrar a carga, portanto essa conexão permanece pendente de teste. Foi fornecido verificador que registra sucesso/falha e métricas do cliente, sem tentativa de escrita. A carga de dados e a leitura PostgreSQL estão concluídas; não se declara o leitor Mongo testado.

## Parte 2 / etapa 5 — 03/12/2026

Implementado Streamlit com páginas Visão geral, Análises e Desempenho, seletor Supabase/Atlas, filtros de período/UF/produto/unidade e estado/ano de destaque. Consultas analíticas agregam no servidor; não carregam toda a fato para depois filtrar. Para o boxplot, apenas preços do recorte já filtrado são retornados em listas por UF. Os dois backends devolvem o mesmo schema normalizado de decimais/datas. Conexões de carga não são usadas: o app lê apenas credenciais readOnly em st.secrets. Conexões com cache_resource e resultados com cache_data TTL 300; opções TTL 900; fonte e tempo original/atendimento/cache aparecem na tela.

Implementadas as dez perguntas da Parte 1 (bandeiras em dois gráficos) e uma visualização adicional de cobertura de UFs/ano. Mapas coropléticos usam a geometria de 27 UFs reaproveitada da Parte 1. Média nacional mantém painel fixo, combustível/unidade separados; lacunas de meses/anos não geram variação artificial. Compra/venda limita pares válidos a 2018–agosto/2020. O recorte do painel é o serviço 2018–2025 com 70.488 fatos, não a Gold completa de 2004–2025; não se declararam novas descobertas exclusivas do histórico ampliado nem integração de segunda fonte.

O autor forneceu MONGODB_READONLY_URI e token ngrok. O verificador Atlas concluiu com 70.488 fatos visíveis e sem ações de escrita, em reports/parte2/leitor_mongo/20261203T174948737800Z. Streamlit 1.68.0, ngrok 1.8.0 e toml 0.10.2 foram instalados no ambiente virtual. O secrets local ignorado contém apenas as duas conexões de leitura e o banco, nunca token ou conexão de carga. Mensagens de erro exibem classe, não URI.

AppTest executou as três páginas e os dois backends sem exceções. Doze cenários de consultas filtradas (anual/mensal/bandeira/compra/qualidade/box em dois recortes) foram comparados diretamente PostgreSQL/Mongo; todos equivalentes, incluindo listas ordenadas de preços para boxplot. Evidências em .validation/teste_painel_final.log e .validation/validacao_painel.json. Os 41 testes locais passaram; scripts compilados e notebook Parte2_05_painel_local validado com nbformat e células compiladas. O teste AppTest foi repetido após acrescentar auditoria/métricas por consulta e concluiu com código 0.

Benchmark real sem cache Streamlit em reports/parte2/benchmark_painel/20261203T175735318671Z: duas consultas, dois tamanhos, dois bancos, cinco repetições válidas mais aquecimento separado, ordem alternada. Oito grupos e 48 execuções brutas, registradas também no CSV central. Foram verificadas equivalências e calculadas medianas/desvios-padrão; cache do servidor/SO não foi limpo. A página Desempenho mostra duração/status, CPU/RAM no tempo, tamanho por representação, latência exploratória e mediana versus linhas com eixo log. Speedup por executores, consultas Silver × Gold e comparação controlada Spark × bancos ainda exigem experimentos adicionais e aparecem como pendências, sem dados fabricados.

O iniciador foi executado em segundo plano, com métricas/logs por sessão. As duas primeiras tentativas de túnel falharam porque NGROK_AUTHTOKEN continha o comando completo ngrok config add-authtoken; foi implementada extração do token e teste unitário. A tentativa reports/parte2/painel/20261203T180208779130Z está executando e publicou https://sporty-mom-tipoff.ngrok-free.dev. Página raiz e /_stcore/health retornaram HTTP 200; validação HTTP registrada na sessão. O teste de UI é AppTest, não uma captura de navegador externo. O link depende do computador/processo ativos; app/parar.py permite sinalizar o encerramento com preservação de evidências. Não foi pedido ao usuário que expusesse HDFS/Docker à internet.

Cada cache miss analítico registra fonte/filtros/status/duração e CPU/RSS local amostrada em reports/parte2/consultas_painel/DATA.jsonl, inclusive falhas. Sessão do servidor grava série de CPU/RSS em reports/parte2/painel/ID; são métricas do cliente/Streamlit local, não de servidores remotos. README, app/README.md e notebook documentam limites, escopo, comandos e credenciais protegidas. O painel público foi deixado ativo conforme a solicitação de publicação por ngrok.

## Ajustes do painel após revisão do autor — 03/12/2026

Corrigida orientação dos contornos para D3/Plotly (exterior horário, buracos anti-horários), preservando GeoJSON original e enquadramento do Brasil. A imagem fornecida mostrava preenchimento do exterior das geometrias. Criada imagem de validação com valores sintéticos em SP/RJ/MG, renderizada em Chrome headless por Kaleido 1.5.2 e inspecionada: somente os estados corretos recebem cor; demais ficam cinza, sem preenchimento de todo o fundo. Evidência `.validation/mapa_corrigido.png`, explicitamente de teste. Não houve acesso ao perfil do navegador do usuário.

A referência principal de aumento passou a ano anterior, mantendo ano inicial em seletor. A janela só calcula variação entre anos consecutivos; a média usa o mesmo painel de UFs. O mínimo de exibição foi reduzido de 30 para 1 por padrão, com controle na barra lateral e contagem no hover. Grupos pequenos deixam de ser omitidos por esse limiar; ausência em um filtro não é declarada como ausência de pesquisa em todo o estado/histórico.

Para liberar 2004–2025 e eliminar perda de grupos pela amostragem, gerados seis resumos sobre toda a Gold de 24.347.881 registros, sem substituir a amostra da etapa 4. Spark/YARN e monitor em `reports/parte2/historico_painel/20261203T190429864305Z`; pacote `data/servico_historico/20261203T190429864305Z`: painel_anual 2.790 linhas, mensal 30.953, bandeira 29.267, compra 2.596, qualidade 2.790 e box 594. Preços usam todos os elegíveis; qualidade conserva contagem total; box contém quartis exatos e cercas por ano/UF/unidade. O ano 2014 continua sem primeiro semestre. Os resumos são aditivos quando necessário: compra agrega somas e quantidades, sem tirar média de médias de tamanhos diferentes.

Publicação acrescentou tabelas/coleções painel_* aos dois bancos, índices e permissões de leitura. Concluiu em `reports/parte2/publicacao_historico/20261203T191821436345Z`, com validação de contagens e total 24.347.881 no PostgreSQL. A mesma soma foi conferida no Atlas via conexão de leitura. Duração registrada 288,45 s, CPU cliente média 1,69%/máxima 49,6%, RSS máxima amostrada 82.247.680 bytes. Evidências adicionadas ao CSV central; tabelas, agregações, documentos e benchmarks da amostra anterior foram preservados.

Validado o novo backend de leitura em 18 cenários (seis conjuntos em três intervalos, incluindo 2004–2006), com equivalência PostgreSQL/Mongo e tolerância numérica 1e-7. Um grupo real de etanol por bandeira em SP/2005 com exatamente uma observação foi retornado nos dois bancos e mantido para o gráfico. AppTest conferiu slider inicial 2004, referência padrão ano anterior, opção ano inicial, páginas de análise, mudança para 2004–2006 e troca de fonte sem exceções/avisos de consulta. Evidências `.validation/teste_historico_painel.log` e `.validation/validacao_historico_painel.json`.

Os 42 testes locais passaram. Scripts compilados e notebook de painel regenerado/validado com as instruções atuais. Somente depois de publicar e validar os dois destinos foi ativado PAINEL_HISTORICO_COMPLETO no .env e HISTORICO_COMPLETO no secrets local ignorado. A sessão pública foi encerrada por sinalizador e reiniciada com a mesma URL https://sporty-mom-tipoff.ngrok-free.dev; página e health check retornaram HTTP 200 na nova sessão `reports/parte2/painel/20261203T192611114265Z`. README e documentação do app atualizados; os gráficos de benchmarks antigos são identificados como medições da amostra anterior, não dos novos resumos completos. O painel foi deixado ativo.


## Preparação da entrega Git — 03/12/2026

O `.gitignore` exclui todo `data/` (Bronze, Silver, Gold e pacotes de serviço), relatórios operacionais de `reports/parte2`, estado Hive/Derby, ambientes, caches, temporários e credenciais. Permanecem os cinco documentos Markdown da raiz de `reports/`, código, notebooks, SQL, dependências, Compose, PDFs, diagrama e recursos de mapas. Nenhum dado ou arquivo local foi apagado. A pasta de trabalho ainda não era um repositório Git; a verificação das regras foi feita com Git em diretório temporário isolado, sem inicializar o projeto.

Para manter a avaliação de desempenho sem distribuir dados ou logs pesados, `tools/preparar_evidencias.py` gerou cerca de 1,2 MiB de métricas em `benchmarks/evidencias/`: tempo, CPU/RAM, status, tamanhos e contagens/latências, sem registros ANP, comandos, URIs ou estado de contêineres. Essas capturas são identificadas como históricas. O painel prioriza relatórios locais quando disponíveis e usa as cópias como alternativa. Sem secrets, abre diretamente em Desempenho e não solicita conexão aos bancos nessa página. O CSV de benchmarks conserva seus valores e teve apenas caminhos de relatórios convertidos em caminhos relativos.

Validação em cópia temporária contendo somente arquivos permitidos: 155 arquivos, aproximadamente 15,6 MiB; 15 verificações de exclusão aprovadas. Comparação local dos arquivos entregues com os segredos configurados não encontrou ocorrências dessas credenciais. AppTest abriu a página de desempenho com as seis visualizações sem diretórios de dados, relatórios de execução ou secrets. Os 42 testes unitários passaram. Links locais do README e dos guias alterados foram conferidos. README, exemplo de configuração e guia `docs/EXECUCAO_PROFESSOR.md` descrevem instalação, avaliação sem bancos e reprodução dos dados com novos IDs e credenciais próprias.
