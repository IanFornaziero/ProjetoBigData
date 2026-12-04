# Série histórica de combustíveis ANP — Big Data e Data Analytics

**Hospedagem do painel:** o repositório também contém os arquivos necessários ao Streamlit Community Cloud. Use `app/streamlit_app.py` como arquivo principal e configure as conexões de leitura nos Secrets da plataforma, conforme o [passo a passo de deploy](app/README.md#deploy-no-streamlit-community-cloud). Os dados das camadas não precisam ser enviados ao GitHub.

**Para executar a entrega a partir de um clone limpo:** siga [docs/EXECUCAO_PROFESSOR.md](docs/EXECUCAO_PROFESSOR.md). Dados Bronze/Silver/Gold, pacotes de serviço, relatórios operacionais, credenciais e ambientes locais são ignorados pelo Git. Código, notebooks, SQL, documentação, mapas e métricas compactas de avaliação permanecem versionados. A página Desempenho pode ser aberta sem bancos ou dados locais; as análises exigem as conexões de leitura, e o processamento completo recria os dados.

A **Parte 1** está em [notebooks/Etapa1.ipynb](notebooks/Etapa1.ipynb), com coleta, análise, silver e visualizações no Colab. A **Parte 2 / etapa 1** começa em [notebooks/Parte2_01_ambiente_ingestao.ipynb](notebooks/Parte2_01_ambiente_ingestao.ipynb) e pode continuar no **Docker local com memória reduzida**, descrito a seguir, ou no [cluster gerenciado pelo Colab](notebooks/Parte2_02_cluster_nuvem.ipynb). As instruções da Parte 1 permanecem mais abaixo.

A **Parte 2 / etapa 2** está em [notebooks/Parte2_02_silver_local.ipynb](notebooks/Parte2_02_silver_local.ipynb), com pipeline em `spark/silver.py` e monitor externo em `benchmarks/executar_silver.py`. O notebook de Silver é local e o notebook de nuvem é uma alternativa de infraestrutura; não são passos que devam ser executados em sequência.

A **Parte 2 / etapa 3** está em [notebooks/Parte2_03_gold_local.ipynb](notebooks/Parte2_03_gold_local.ipynb), com [dicionário Gold](warehouse/dicionario_gold.md), [dez consultas SQL](warehouse/consultas.sql), pipeline em `spark/gold.py` e controle de execução/desempenho em `benchmarks/executar_gold.py`.

A **Parte 2 / etapa 4** tem as [instruções de carga e acesso aos bancos](servico/README.md) e o [documento de comparação dos modelos, item 4.3](docs/comparacao_modelos_etapa4.md). O controlador é local, enquanto **Supabase e MongoDB Atlas ficam na nuvem**, conforme o PDF. A Gold completa de 24.347.881 observações foi concluída; os bancos de serviço recebem um recorte comum para respeitar o orçamento de armazenamento.

O [notebook Parte2_04_bancos_local.ipynb](notebooks/Parte2_04_bancos_local.ipynb) controla a mesma exportação e carga. Confira relatórios existentes antes de executar publicação novamente.

As conexões reais foram preservadas no `.env` local ignorado, e `.env.example` contém somente placeholders. Instale `python -m pip install -r servico/requirements.txt`, teste com `python servico/publicar.py --verificar`, prepare com `python benchmarks/executar_servico.py` e publique com `python servico/publicar.py --pacote data/servico/ID`. Não rode publicação novamente sobre um schema `dw` ocupado. Os detalhes de retomada por banco, leitor do painel, limites, resultados e comparação estão em [servico/README.md](servico/README.md).

## Parte 2 — etapa 5: painel e visualizações

**Atualização dos gráficos:** mapas com orientação corrigida; variação contra o ano anterior como principal, mantendo ano inicial; mínimo padrão de uma observação; histórico completo 2004–2025 por resumos de toda a Gold. A amostra anterior da etapa 4 permanece separada. Detalhes em [app/ATUALIZACOES_HISTORICO.md](app/ATUALIZACOES_HISTORICO.md). O modo histórico só é ativado depois da publicação e validação nos dois bancos; 2014 conserva apenas o segundo semestre.

O gráfico de duração das execuções usa numeração **1 a N**, em ordem cronológica, com data/ID original disponível no hover.

O seletor de CPU/RAM mostra nomes por processo e número da tentativa (ex.: `limpeza_dados_spark 1`, `carga_bancos 2`), acompanhado de nota explicativa e status. O nome do processo também aparece no hover do gráfico de duração.

O [painel Streamlit](app/README.md) inclui as dez visualizações combinadas, uma análise de cobertura das UFs, duas fontes de leitura, filtros no banco e seis gráficos de desempenho. Código em [app/streamlit_app.py](app/streamlit_app.py). Para iniciar:

O [notebook Parte2_05_painel_local.ipynb](notebooks/Parte2_05_painel_local.ipynb) reúne o controle local e os resultados do benchmark do painel.

```powershell
python -m pip install -r app/requirements.txt
python app/iniciar.py --ngrok
```

Para encerrar: `python app/parar.py`. Sem ngrok: `python app/iniciar.py` e abra `http://localhost:8501`. O Docker pode ficar desligado durante a consulta do painel; os bancos são remotos. O iniciador prepara `st.secrets` a partir das conexões readOnly no `.env`, sem expor token ou credenciais. O leitor Atlas foi testado em 03/12 com 70.488 fatos visíveis e sem privilégios de escrita.

Endereço publicado e validado em 03/12/2026: **https://sporty-mom-tipoff.ngrok-free.dev**. Depende de o processo/computador continuar ligado; o endereço efetivo está no último `reports/parte2/painel/ID/resumo.json`. As instruções de filtros, cache, relatórios, medições e limitações estão em [app/README.md](app/README.md). O painel agora cobre **2004–2025 com resumos da Gold completa**, enquanto a amostra original de 2018–2025 continua preservada nos bancos. Comparações de speedup e Silver × Gold ainda dependem de experimentos adicionais; o painel não inventa dados para esses requisitos.

**Carga real concluída em 03/12/2026:** pacote `data/servico/20261203T134706243100Z`, com 70.488 fatos de 2018–2025 e seis dimensões completas. Relatório em [resumo da publicação](benchmarks/evidencias/servico/20261203T135337662088Z/resumo.json). PostgreSQL: dez consultas validadas, três EXPLAIN ANALYZE, schema `dw` de 38,31 MB e login `anp_painel` testado para SELECT sem INSERT. Mongo: banco `dw_anp_20261203t135337662088z`, seis consultas nativas validadas e quatro materializadas conferidas; armazenamento 41,35 MB mais 12,24 MB de índices (dados lógicos 112,79 MB). Não é necessário repetir essa carga. O leitor Atlas também foi configurado pelo autor e testado em 03/12/2026: 70.488 fatos visíveis, sem ações de escrita. A conexão está somente no `.env` e no secrets local ignorado.

## Parte 2 — opção local para computador com 12 GB de RAM

**12 GB dedicados ao Docker não são um requisito mínimo.** A configuração original permitia até 9,75 GiB somados entre contêineres. A opção [docker-compose.leve.yml](docker-compose.leve.yml) reduz essa soma para **5,5 GiB**, mantendo Hadoop, HDFS com dois DataNodes/duas réplicas, YARN e Spark. Use os dois arquivos Compose nos comandos; executar apenas o original mantém os limites anteriores.

Recomendação inicial: limite a VM Docker/WSL a **7 GB**, deixando aproximadamente **5 GB para Windows e aplicativos** em um PC com 12 GB. Esses são limites de configuração, não medições de consumo nem garantia de desempenho. A VM precisa de memória além dos contêineres. Feche aplicativos pesados durante a execução. Este modo usa um executor Spark com um núcleo, heap de 512 MiB e overhead de 384 MiB; cada NodeManager oferece 1024 MiB ao YARN. O ApplicationMaster e o executor podem ocupar workers diferentes. Dois workers não significam dois executores simultâneos nesta configuração.

Os 50 milhões de registros não precisam caber todos na RAM: deverão ser processados em partições, com uso de disco quando necessário. Isso não garante que qualquer consulta futura caberá nesta configuração; `collect()`, conversão integral para pandas e operações com grande estado exigem cuidado nas próximas etapas. Este ajuste prepara a etapa 1; ainda não houve validação do cluster em execução nesta máquina.

### Limitar memória no Windows/WSL 2
CASO QUEIRA LIMITAR O USO DE MEMÓRIA IGUAL EU (IAN), CASO NÃO PODE IGNORAR
Se o Docker Desktop usa WSL 2, abra ou crie `%USERPROFILE%\.wslconfig` **no Windows**, mesclando com configurações existentes:

```ini
[wsl2]
memory=7GB
swap=4GB
```

Há um [arquivo de exemplo](hdfs/wslconfig.example). O limite se aplica a todas as distribuições WSL 2 juntas; a swap ocupa disco e pode reduzir a velocidade, não equivale a RAM extra. Salve o trabalho nos terminais WSL, encerre o Docker Desktop, execute `wsl --shutdown` no PowerShell e abra o Docker Desktop novamente. O comando encerra as sessões WSL. Se usa o backend Hyper-V, ajuste memória/swap nas configurações de recursos do Docker Desktop. Referências: [configuração WSL da Microsoft](https://learn.microsoft.com/en-us/windows/wsl/wsl-config) e [backends do Docker Desktop](https://docs.docker.com/desktop/features/vmm/).

### Subir e verificar o laboratório

Na pasta deste projeto, com Docker Desktop aberto e usando contêineres Linux:

```powershell
docker compose -f docker-compose.yml -f docker-compose.leve.yml config --quiet
docker compose -f docker-compose.yml -f docker-compose.leve.yml up -d --build
docker compose -f docker-compose.yml -f docker-compose.leve.yml ps
docker stats --no-stream
docker compose -f docker-compose.yml -f docker-compose.leve.yml exec client python3 hdfs/auditar.py
docker compose -f docker-compose.yml -f docker-compose.leve.yml exec client spark-submit spark/verificar_ambiente.py
```

O build inicial baixa Java/Hadoop/Spark e pode demorar; acompanhe a saída. A auditoria salva as versões e recursos declarados em `reports/parte2/ambiente/`. O teste Spark roda sobre YARN e gera apenas 1.000 linhas técnicas, que não contam como dados reais. As interfaces locais são NameNode em `http://localhost:9870` e YARN em `http://localhost:8088`. Confira o consumo durante o teste com `docker stats`; para diagnóstico, use `docker compose -f docker-compose.yml -f docker-compose.leve.yml logs --tail 100`.

### Levar a coleta do Colab ao HDFS local

A coleta pode continuar no Colab. Para seguir esse caminho:

1. Execute a coleta ampliada em `notebooks/NotebookCompleto`, no Colab, com raiz `/content/drive/MyDrive/Projeto_BigData`. Se essa coleta já terminou sem erros, não precisa repetir. A coleta antiga da Parte 1 não substitui automaticamente o histórico ampliado da Parte 2.
2. No Google Drive, abra **Meu Drive → Projeto_BigData**. Baixe a pasta `data/bronze/anp/originais` e a pasta `reports/parte2`. Se o download vier compactado em ZIP, extraia antes de continuar; ZIPs que já eram arquivos originais da ANP devem ser preservados.
3. Coloque as pastas extraídas dentro do projeto local que contém `docker-compose.yml`, nos destinos da tabela abaixo. Copie também todas as subpastas e arquivos internos, preservando os nomes. Se o destino já existe, mescle o conteúdo, sem apagar outras coletas ou relatórios.

| Pasta dentro de Meu Drive/Projeto_BigData | Destino neste computador |
| --- | --- |
| `data/bronze/anp/originais` | `\<caminho_projeto>\data\bronze\anp\originais` |
| `reports/parte2` | `\<caminho_projeto>\reports\parte2` |

Ao terminar, a estrutura deve ser assim (os nomes de arquivos e o ID abaixo são ilustrativos):

```text
<caminho_projeto>\
├── docker-compose.yml
├── docker-compose.leve.yml
├── data\bronze\anp\originais\
│   ├── ca-2004-01\
│   │   └── arquivo_original_da_anp.csv
│   └── ... demais semestres ...
└── reports\parte2\
    ├── ultima_coleta.json
    └── coleta\
        └── ID_DA_COLETA\
            ├── manifesto.json
            ├── resumo.json
            └── ... demais relatórios ...
```

Confira se o download não criou uma pasta duplicada como `originais/originais` ou `parte2/parte2`. O manifesto é o arquivo que relaciona os originais à coleta: ele deve acompanhar os dados. Não é preciso copiar Parquets, silver, gold ou CSVs extraídos separadamente para esta ingestão.

4. Abra `reports/parte2/ultima_coleta.json`: o campo `manifesto` indica o ID da coleta mais recente. Localize a pasta com esse ID em `reports/parte2/coleta/`. O caminho gravado pode começar com `/content/drive/`, mas você usará o manifesto da cópia local.
5. Com o Docker iniciado, execute no terminal **na pasta Etapa1**, substituindo `SEU_ID` pelo ID identificado:

```powershell
docker compose -f docker-compose.yml -f docker-compose.leve.yml exec client python3 -m src.ingestao_parte2 hdfs --raiz /workspace --manifesto /workspace/reports/parte2/coleta/<SEU_ID>/manifesto.json
```

Substitua `SEU_ID` pelo diretório real da coleta. O script procura os originais pela estrutura relativa mesmo se o manifesto contém caminhos do Colab, verifica hashes, ingere no HDFS, espera duas réplicas e salva as evidências em `reports/parte2/hdfs/`. Um volume abaixo de 50 milhões continua insuficiente para o trabalho: não há multiplicação artificial de registros.

**Por que `/workspace` no comando?** O Compose já compartilha esta pasta `Etapa1` com o contêiner usando o nome `/workspace`. Assim, `Etapa1/reports/parte2/...` no Windows aparece como `/workspace/reports/parte2/...` dentro do Docker. Você não precisa criar uma pasta chamada `workspace` no Windows nem copiar os arquivos manualmente para dentro de um contêiner. Salvar os arquivos aqui é a transferência para o disco local; o comando acima faz a etapa seguinte, de ingestão no HDFS.

Reserve espaço para os originais locais, duas réplicas no HDFS, imagens Docker e arquivos temporários. **Menos RAM não reduz a necessidade de armazenamento.** Não há estimativa de espaço final sem os tamanhos reais da coleta.

Para liberar memória após o uso, execute:

```powershell
docker compose -f docker-compose.yml -f docker-compose.leve.yml down
```

Esse comando mantém os volumes HDFS. **Não acrescente `-v`**: essa opção apaga os volumes e seus dados.

## Parte 2 — etapa 2: processamento Silver com PySpark

A etapa 2 usa somente os dados automotivos da ANP, **sem segunda fonte/IBGE**, conforme decisão do autor. Isso é uma adaptação do escopo e não deve ser declarado como integração concluída. `ca-2014-01` fica na Bronze para auditoria, mas é excluído da leitura: seu manifesto contém assinatura ZIP interpretada como CSV. Nenhuma linha desse semestre entra na Silver ou no benchmark de leitura.

Na ingestão `20261130T173713258391Z`, os outros 43 semestres somam **24.347.881 registros**, segundo o manifesto. O resumo original inclui uma contagem inválida do arquivo compactado e permanece como evidência histórica, sem reescrita. **A meta de 50 milhões não foi atingida.** O relatório deve apresentar isso como limitação do recorte/fonte utilizado e registrar a decisão de não acrescentar outra base, sem declarar o requisito atendido ou atribuir uma falha técnica ao provedor.

### Executar no computador com Docker

Use Python do Windows/host para iniciar o monitor, **fora do contêiner**. Esse monitor usa apenas a biblioteca padrão; não precisa instalar PySpark no Windows nem reconstruir a imagem Docker. O Spark já existe na imagem e os scripts são compartilhados pelo volume `/workspace`. Não execute dois jobs ao mesmo tempo neste ambiente de memória reduzida.

Primeiro, na raiz `Etapa1`, com os serviços Docker já iniciados, faça um teste real de apenas um ano:

```powershell
python benchmarks/executar_silver.py --manifesto reports/parte2/hdfs/20261130T173713258391Z/manifesto_hdfs.json --anos 2025 --repeticoes 1 --limite 1800
```

Depois, para todos os anos, com cinco repetições válidas mais um aquecimento por modo de leitura:

```powershell
python benchmarks/executar_silver.py --manifesto reports/parte2/hdfs/20261130T173713258391Z/manifesto_hdfs.json --repeticoes 5 --limite 1800
```

Esse comando mantém o orçamento de 30 minutos e pode terminar como timeout antes de gerar a Silver completa. A tentativa real `20261202T083706495839Z` confirmou esse limite: concluiu o benchmark e a validação de 2004/2005, mas foi encerrada ao começar 2006. Para tentar **gerar a camada completa** com um orçamento maior, separadamente da avaliação com teto de 30 minutos, use por exemplo:

```powershell
python benchmarks/executar_silver.py --manifesto reports/parte2/hdfs/20261130T173713258391Z/manifesto_hdfs.json --repeticoes 1 --limite 14400
```

`14400` permite até quatro horas; não é uma estimativa nem garantia de duração. Não aumenta os limites de RAM. O valor e a finalidade da tentativa ficam registrados; preserve o timeout de 30 minutos como resultado de desempenho, sem substituí-lo pela execução mais longa. `--repeticoes 1` permite gerar a camada com uma comparação exploratória, mas não atende ao protocolo de cinco repetições válidas do benchmark final. O pipeline atual cria outro snapshot e recomeça a leitura: não retoma automaticamente os anos do snapshot parcial anterior.

Cada execução é independente e cria um snapshot próprio: não concatene o teste de 2025 com a execução completa. O limite de 1800 segundos vale para o job inteiro, incluindo a comparação de leitura. Em uma máquina pequena, a série completa pode exceder esse tempo: a falha será um resultado registrado, não um sucesso. O parâmetro `--limite` é configurável; registre qualquer alteração na interpretação dos testes. O log é atualizado em `reports/parte2/silver/ID/execucao.log`; acompanhe esse arquivo e `amostras.jsonl` durante o processamento.

### Regras e saída da Silver

O job [spark/silver.py](spark/silver.py) usa `StructType` explícito com strings na entrada, sem inferência na limpeza; permite erros de parsing com coluna de auditoria; harmoniza layouts por nome; interrompe colisões de nomes ou ausência de campos obrigatórios. Preserva CNPJ/CEP como strings, converte data para DATE e preços para DECIMAL(18,4), padroniza nomes e marcadores de ausência. Não imputa preços, não elimina duplicados e não remove outliers. Campos tipados inválidos ficam nulos, acompanhados do valor original e de flags, conforme a política da Parte 1.

**Codificações Python/Java:** o manifesto mantém os nomes detectados pelo coletor (`utf-8-sig`, `latin-1` etc.). O job traduz os aliases para os nomes equivalentes aceitos pelo Java (`UTF-8`, `ISO-8859-1`, `windows-1252`) e verifica o suporte na JVM antes de preparar ZIPs ou iniciar o benchmark. A tradução muda apenas a opção de leitura; não converte os bytes nem reescreve a Bronze. `codificacoes.json` registra o nome original e o utilizado no Spark. O log identifica recurso, charset e repetição antes de cada leitura.

A execução completa `20261202T081204360320Z` falhou em `ca-2021-02` por `UnsupportedCharsetException: latin-1`: não foi timeout nem uma exceção de memória. O monitor registrou 773 s (12 min 53 s), CPU média agregada 134,52%/máxima 312,87% e RAM média 2,80 GiB/máxima 3,42 GiB, sem erros de amostragem. A falha ocorreu no benchmark de leitura, antes de gravar a Silver; não gerou snapshot concluído. O job informou limpeza dos temporários concluída. Preservei esse relatório como resultado de falha. Com a correção de aliases em `spark/silver.py`, repita o comando completo sem `--anos`; não é necessário coletar novamente, editar manifestos ou reconstruir a imagem. Uma próxima tentativa recebe novo ID e ainda deve ser validada até a conclusão.

**CSV e ZIP são aceitos.** O job identifica ZIP pela assinatura dos bytes, copia cada pacote original do HDFS para um diretório temporário no driver, verifica SHA-256, extrai somente os membros CSV inventariados (validando CRC e hash) e envia os CSVs para `/datalake/temporario/anp_silver/execucao=ID/`. Essa área HDFS permite que qualquer executor leia os arquivos; os caminhos locais do Colab não são usados. O ZIP da Bronze não é alterado e `arquivo_origem` continua apontando para ele. `fontes_leitura.json` relaciona originais e caminhos de leitura. Nomes internos do ZIP não viram caminhos de extração, evitando sobrescrita fora do temporário.

Reserve disco para um pacote e seus CSVs no driver e para os CSVs descompactados no HDFS temporário (com replicação). O job tenta remover somente sua área temporária no `finally`, em sucesso ou falha, e registra o resultado em `resumo.json`. Se o processo for morto à força, podem restar temporários. O tempo total monitorado inclui a preparação ZIP; os tempos comparativos de schema começam depois dela. Registros totalmente vazios são excluídos da contagem nos dois modos, conforme o inventário, sem editar os originais.

Se uma execução antiga falhou com **`Layout não suportado para leitura direta: ca-2025-01`**, a causa era a limitação da primeira versão do job, que aceitava somente CSV direto. Os semestres de 2025 são ZIPs válidos. Execute novamente o mesmo comando após atualizar `spark/silver.py`: não é necessário coletar, baixar, extrair manualmente ou ingerir a Bronze outra vez, nem reconstruir a imagem. O volume Docker já compartilha os scripts atualizados. O relatório de falha anterior é preservado e a nova tentativa ganha outro ID. A exclusão de 2014/1 continua valendo por decisão do autor.

Há DataFrame API na limpeza, Spark SQL para quartis exatos e janela `row_number` para marcar duplicados exatos dentro do ano. O mapeamento fixo UF/região decodifica a geografia sem consulta externa. A detecção IQR usa ano/produto/UF/unidade, no mínimo 30 observações e IQR positivo. Os dados são processados por ano e o intermediário usa persistência em disco, evitando guardar o histórico completo na RAM.

A saída é `/datalake/silver/anp/execucao=ID/ano=AAAA/uf_particao=UF/`, com Parquet ZSTD. Ano e UF têm cardinalidade controlada e correspondem aos filtros analíticos frequentes. `uf_particao` conserva a convenção da Parte 1, com `UF_AUSENTE` para UF nula. Datas inválidas usam o ano de origem para particionamento. A coluna `ano_origem` permite conferir contagens mesmo quando há data fora do ano/semestre esperado.

O job compara contagem lida/gravada com a do manifesto, gera nulos por coluna, flags de qualidade e contagens por partição. Um diretório parcialmente escrito **não é uma Silver concluída**. Consuma somente snapshots com `_ETAPA2_CONCLUIDA` e `resumo.json` de status `concluido`.

### Comparação com a Parte 1

Sem a Silver antiga acessível ao Spark, o relatório registra a comparação como **pendente**; não inventa equivalência entre a base ampliada e os 7 milhões da Parte 1. Para validar, copie os Parquets do snapshot da Silver da Parte 1 para um diretório separado no HDFS (não a pasta do ponteiro JSON) e acrescente ao comando:

```text
--parte1 /datalake/referencia/parte1
```

O job lê Parquets recursivamente e compara contagens por ano/semestre no recorte comum. Se divergem, a execução falha e registra as diferenças em `comparacao_parte1.json`. Essa checagem de totais não prova equivalência de cada valor tratado. Preserve os mesmos arquivos, recorte e data de referência para uma comparação justa. Não misture vários snapshots da Parte 1 no diretório de referência.

### Relatórios de desempenho, inclusive falhas

O monitor [benchmarks/executar_silver.py](benchmarks/executar_silver.py), executado no host, amostra CPU e RAM dos **cinco contêineres**, somando valores do mesmo instante. Por isso inclui driver, executor e serviços Hadoop/YARN. Salva `amostras.jsonl` progressivamente, CPU média ponderada pelo intervalo e máxima, RAM média/máxima, tempo total, retorno do processo, configuração Compose e estado/OOM dos contêineres quando disponível. A saída fica em `reports/parte2/silver/ID/`:

| Arquivo | Conteúdo |
| --- | --- |
| `desempenho.json`, `relatorio_desempenho.md` | Status do processo, duração, CPU/RAM e falhas de monitoramento |
| `amostras.jsonl` | Série de recursos por contêiner e total; erros de amostragem |
| `execucao.log` | Saída completa do Spark e exceções |
| `resumo.json`, `fontes.json` | Status do job, versões, application ID, arquivos incluídos e exclusão |
| `fontes_leitura.json` | Correspondência entre originais Bronze e CSVs diretos/temporários usados pelo Spark |
| `tempos_leitura.json`, `comparacao_schema.json` | Tempos brutos, aquecimento, mediana e desvio-padrão de schema explícito/inferido |
| `validacao.json`, `log_limpeza.json`, `schema.json` | Totais, partições, nulos, qualidade, decisões e tipos |
| `plano_execucao.txt`, `eventos/` | Plano Spark, event logs, tarefas, estágios e shuffle |

As ações do benchmark calculam um hash de todos os campos e agregam contagem/soma, forçando parsing além de um `count()` que poderia podar colunas. Os modos alternam a ordem entre repetições. Cache Spark é limpo; cache do SO/HDFS não é esvaziado. Aquecimento é separado. Inferência é usada só para medir e nunca transforma identificadores da Silver em números. Os tempos por modo ficam no JSON; CPU/RAM são do **job completo**, não de cada repetição isolada. O protocolo amplo de comparação entre tecnologias fica para a etapa de benchmarks.

`benchmarks/resultados.csv` recebe uma linha por execução do pipeline, incluindo falha, interrupção ou timeout. CPU 100% corresponde aproximadamente a um núcleo: o total pode superar 100%. RAM usa a convenção do `docker stats` em Linux (cache subtraído); não é RAM total do Windows nem RSS só do executor. Os máximos são **picos amostrados**, podendo perder eventos entre medições. Perdas de amostragem são registradas; falta de métricas aparece como null, nunca como zero inventado. Referências: [Docker stats](https://docs.docker.com/reference/cli/docker/container/stats/) e [leitura CSV Spark 3.5.7](https://spark.apache.org/docs/3.5.7/sql-data-sources-csv.html).

O comando interno usa `timeout` para encerrar o Spark ao atingir o limite. Se o terminal/monitor morrer à força, o computador desligar ou o Docker parar, podem restar apenas amostras e resumo inicial: nenhum programa garante relatório final nesses casos. Após interrupções, confira a interface YARN (`http://localhost:8088`) e aplicações ainda ativas antes de iniciar outro job. O status final do monitor não substitui o resumo do job nem a checagem do marcador da Silver.

**Como reconhecer timeout sem traceback:** `codigo_saida: 124` em `desempenho.json` indica que o comando `timeout` atingiu o limite. O Spark pode registrar `Successfully stopped SparkContext`/`exitCode 0` durante seu desligamento, mesmo que o pipeline não tenha terminado. O sinal TERM também pode impedir o `finally` Python: nesse caso `resumo.json` pode continuar em `iniciado` e os temporários podem restar. A versão atual do monitor classifica retorno 124 como `status: timeout` com motivo explícito; as evidências anteriores continuam preservadas com sua classificação original.

Na tentativa `20261202T083706495839Z`, o monitor registrou 1810,90 s, retorno 124, RAM máxima amostrada 3,80 GiB e nenhuma falha de amostragem. A validação parcial contém 1.196.848 linhas de 2004 e 1.654.542 de 2005. Houve encerramento pelo orçamento de 1800 s, sem indicação de uma nova exceção de dados nesse ponto. **Esse diretório não é uma Silver concluída**, ainda que existam Parquets e relatórios parciais; não o selecione para a Gold sem o marcador de conclusão.

Durante a execução, use Spark UI em `http://localhost:4040` e YARN para examinar estágios; após encerrar, use os event logs e o resumo de tarefas/shuffle em `desempenho.json`. O plano contém scans, janela/sort dos duplicados, agregações e joins dos limites IQR. Guarde capturas da UI para o relatório; não declare análise de estágios reais com base apenas no código.

## Parte 2 — etapa 3: Gold dimensional e catálogo

O modelo segue [o diagrama fornecido](Diagrama%20ER%20de%20banco%20de%20dados.jpeg). Por decisão do autor, `dim_revenda` continua com **CNPJ e nome do estabelecimento**; o preço de venda foi acrescentado à fato como `preco_venda`, e foram incluídos `dim_tempo` e `fk_tempo`. O nome `valor_revenda` do desenho não foi usado como atributo do estabelecimento: preços dependem de posto, combustível e data. A relação `dim_localidade → dim_endereco` foi preservada; portanto o modelo é um **floco de neve**, adaptação do esquema estrela pedido no PDF, e deve ser descrito assim no relatório.

O dicionário para o relatório está em [warehouse/dicionario_gold.md](warehouse/dicionario_gold.md). Cada execução gera também um dicionário com **tipos efetivos**, agregações e resultados SQL em `reports/parte2/gold/ID/dicionario_gold.md`. O diagrama no relatório não foi alterado automaticamente: acrescente nele preço de venda na fato, tempo/FK e nome da revenda conforme esse ajuste.

### Rodar a Gold

Com o Docker já iniciado, na raiz do projeto:

```powershell
python benchmarks/executar_gold.py
```

O controlador seleciona a última Silver **concluída** dos relatórios locais e imprime seu caminho. Você pode escolher explicitamente:

```powershell
python benchmarks/executar_gold.py --silver /datalake/silver/anp/execucao=20261130T202553253113Z --ano-inicio 2018 --ano-fim 2025 --ano-destaque 2025 --uf SP --limite 1800
```

O snapshot acima contém apenas **2025 (804.617 registros)**. Isso permite construir o DW e testar consultas, mas não permite responder a toda a evolução 2018–2025 nem à comparação compra/venda 2018–agosto/2020. `resumo.json` informa anos disponíveis/ausentes; `respostas.json` registra consultas sem dados. Para as dez respostas históricas completas, primeiro conclua uma Silver com o recorte completo e selecione esse snapshot. Não junte o teste de 2025 com a execução completa, pois duplicaria observações.

### Modelo e validações

Uma linha de `fato_preco_combustivel` representa uma observação da Silver. **Todas as linhas são preservadas**, incluindo inválidos e duplicados sinalizados, para permitir as análises de cobertura e qualidade. As análises de preço usam `elegivel_preco` (válido, não duplicado, preço positivo). Outliers não são removidos. A compra é nula quando não informada; acréscimo sobre compra não é lucro.

As seis dimensões são `dim_tempo`, `dim_combustivel`, `dim_localidade`, `dim_endereco`, `dim_revenda` e `dim_bandeira`. Preços ficam em DECIMAL(18,4), datas em DATE, CNPJ e número de rua em STRING. `id_preco` é BIGINT único no snapshot, materializado antes dos joins; não é identificador estável entre execuções. PKs das dimensões são hashes técnicos BIGINT determinísticos com namespace, valores e nulos explícitos; o job verifica colisões, unicidade, integridade das FKs e preservação da contagem Silver/fato. Parquet/Hive não impõe PK/FK automaticamente.

`dim_localidade` tem granularidade de município/UF/região **no endereço observado**, porque contém `fk_endr`; não é uma tabela com uma única linha por município. `dim_revenda` identifica a combinação CNPJ/nome observada. A bandeira é ligada à fato, preservando a informação de cada coleta, sem assumir que o posto sempre teve a mesma bandeira. Valores ausentes permanecem nulos em membros gerados a partir dos atributos; as chaves técnicas desses membros são preenchidas, evitando FKs órfãs. Nenhum código IBGE é inventado.

A fato é particionada por `ano_origem`; dimensões ficam sem partição por serem menores. A execução materializa uma base temporária em disco/HDFS para fixar os IDs e tenta removê-la no final. A Gold fica em `/datalake/gold/anp/execucao=ID/`. Consuma apenas execuções com `resumo.json` concluído e marcador `_ETAPA3_CONCLUIDA`.

### Catálogo persistente e consultas

As tabelas e views são registradas no catálogo Hive/Spark em um banco **`anp_gold_ID`**. O nome real fica em `resumo.json`. Metadados Derby ficam em `warehouse/metastore_db` no volume compartilhado; os dados continuam no HDFS. Preserve ambos. Derby tem um único escritor; não abra outra sessão Hive enquanto o pipeline roda. Esse catálogo é local ao ambiente, não é um serviço Hive distribuído em produção.

Para abrir depois, use uma sessão com os mesmos parâmetros, por exemplo dentro de `docker compose -f docker-compose.yml -f docker-compose.leve.yml exec client pyspark`:

```python
from pyspark.sql import SparkSession
spark = (SparkSession.builder.enableHiveSupport()
    .config("spark.sql.warehouse.dir", "hdfs:///datalake/catalogo/warehouse")
    .config("spark.hadoop.javax.jdo.option.ConnectionURL", "jdbc:derby:/workspace/warehouse/metastore_db;create=true")
    .getOrCreate())
spark.sql("SHOW DATABASES").show(truncate=False)
# Substitua anp_gold_ID pelo nome real em resumo.json:
spark.sql("SHOW TABLES IN anp_gold_ID").show(truncate=False)
```

No shell `pyspark` padrão a sessão pode já ter sido criada: prefira iniciar o shell com `--conf spark.hadoop.javax.jdo.option.ConnectionURL=jdbc:derby:/workspace/warehouse/metastore_db;create=true` (proteja o valor inteiro com aspas no terminal, pois contém ponto e vírgula) e a configuração de warehouse antes da sessão. Para automação, siga o padrão de criação de sessão de `spark/gold.py`. `catalogo.sql` guarda os DDLs e locations; ao recriar um catálogo sem seus metadados, recupere também as partições externas da fato com `MSCK REPAIR TABLE banco.fato_preco_combustivel`.

São materializadas três agregações: **preços por ano/UF**, **preços mensais por UF** e **preços por bandeira/ano/UF**. As dez consultas estão em [warehouse/consultas.sql](warehouse/consultas.sql), parametrizadas e portáveis para as próximas etapas com os ajustes de dialeto necessários. A execução salva o SQL com parâmetros resolvidos e os resultados em tabelas Parquet registradas e CSVs agregados:

| Consulta | Pergunta/visualização da Parte 1 |
| --- | --- |
| 01 | Aumento da média nacional, média simples das UFs em painel fixo |
| 02 | Quanto etanol é mais barato que gasolina, em UFs comparáveis |
| 03 | Preços e ranking por UF/combustível para mapa |
| 04 | Variação anual por UF/combustível para mapa |
| 05 | Gasolina e etanol por bandeira em SP/2025 |
| 06 | Acréscimo sobre compra por bandeira, SP, 2018–agosto/2020 |
| 07 | Crescimento da quantidade de registros da pesquisa |
| 08 | Quartis e limites para boxplot da gasolina por UF |
| 09 | Evolução mensal, variações e ranking de altas/quedas |
| 10 | Qualidade: entrada, válidos e aptos para análise |

O intervalo padrão das consultas é **2018–2025**, mesmo que a Silver cubra 2004–2025. Para explorar todo o histórico use `--ano-inicio 2004`. Mantenha unidades separadas. Por padrão, médias/grupos de preço exigem 30 observações (`--min-observacoes`); compra/venda usa pares preenchidos válidos. Crescimento de registros mede volume de observações da pesquisa, não crescimento do mercado. As consultas 07/10 usam todas as linhas no mesmo universo de entrada, sem comparar uma Gold filtrada com uma Bronze de outro recorte.

### Evidências e desempenho

Os relatórios ficam em `reports/parte2/gold/ID/`: `resumo.json`, `validacao.json`, `tabelas.json`, `schema_gold.json`, `dicionario_gold.md`, `catalogo.sql`, `consultas_executadas.sql`, `consulta_01.csv` a `consulta_10.csv`, `respostas.json`, `plano_consulta01.txt`, `eventos/`, log e desempenho. Falhas usam o mesmo monitor externo da etapa 2, com CPU/RAM média/máxima amostrada dos cinco serviços, duração, tarefas/shuffle e registro em `benchmarks/resultados.csv`. Resultados sintéticos de validação são identificados como `smoke_gold_35_linhas` e não devem ser tratados como benchmark da série real. O protocolo de cinco repetições por tecnologia permanece para a etapa de benchmarks.
