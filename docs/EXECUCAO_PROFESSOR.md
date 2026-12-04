# Executar a partir do repositório

O repositório entrega código, notebooks, SQL, diagrama, documentação, mapas e métricas necessárias à avaliação. **Bronze, Silver, Gold e pacotes de serviço não são versionados**. Logs completos, estado Hive/Derby, ambiente virtual e credenciais também ficam fora. Todos os arquivos locais continuam preservados no computador do autor; o `.gitignore` somente controla o versionamento.

## 1. Instalar

Na raiz do projeto, no Windows/PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt -r servico/requirements.txt -r app/requirements.txt
.\.venv\Scripts\python.exe -m unittest discover -s tests
```

As bibliotecas dos scripts e do painel ficam no ambiente novo. As dependências de notebooks (`nbformat`) e leitura das exigências PDF (`pypdf`) são opcionais para execução dos geradores/validações documentais. Os notebooks já estão entregues. Em Linux, substitua o executável por `.venv/bin/python`; o ambiente Hadoop/Spark usa contêineres Linux.

## 2. Avaliar desempenho sem dados ou credenciais

```powershell
.\.venv\Scripts\python.exe -m streamlit run app/streamlit_app.py
```

Abra `http://localhost:8501`. Sem secrets, o app abre em **Desempenho**, utilizando `benchmarks/resultados.csv` e `benchmarks/evidencias/`. Os gráficos mantêm tempos, falhas/timeouts, CPU/RAM, tamanhos e medianas medidas. São **evidências históricas**, não novas execuções ou dados simulados. As amostras de recursos contêm somente tempo, CPU e RAM; as cópias de resumos não incluem URIs, comandos, credenciais, estado de contêiner ou registros ANP.

Essas métricas têm cerca de 1,2 MiB e substituem, para avaliação, os logs pesados excluídos. Novos relatórios locais prevalecem sobre as cópias históricas quando ambos existem. A medida do Parquet fica preservada como número em `benchmarks/evidencias/armazenamento.json`, sem enviar o arquivo de dados.

## 3. Consultar as análises nos bancos

Copie `.env.example` para `.env` e preencha suas próprias conexões ou credenciais de leitura fornecidas separadamente pelo autor. Nenhuma chave real acompanha o Git. Para o painel, preencha `SUPABASE_READONLY_DB_URL`, `MONGODB_READONLY_URI` e `MONGODB_PANEL_DATABASE` (nome do banco onde os dados foram carregados); use `PAINEL_HISTORICO_COMPLETO=true` quando as tabelas/coleções `painel_*` já existirem nos dois destinos.

```powershell
.\.venv\Scripts\python.exe app/iniciar.py
```

O iniciador cria o secrets local ignorado com as conexões de leitura. Use `--ngrok` somente se quiser publicar um link e tiver seu `NGROK_AUTHTOKEN`. O link do autor no README é temporário: não é requisito para rodar o clone. O painel consulta bancos remotos e não precisa do Docker ligado após a carga. Sem acesso a esses bancos, somente as evidências de desempenho funcionam; não há fallback para resultados analíticos inventados.

## 4. Reproduzir todo o processamento

1. **Coleta:** execute `notebooks/NotebookCompleto.ipynb` a partir dos scripts da etapa 2, a etapa 1 foi preservada no notebook completo e juntamente está no notebook entregue na parte 1 separadamente, execute-os no Colab com seu Drive. O recorte automotivo é 2004–2025. Os arquivos baixados não acompanham o Git.
2. **Ambiente:** siga a seção Docker com memória reduzida do README e use os dois arquivos Compose. Cada instalação cria seus próprios volumes HDFS e metastore.
3. **Bronze:** copie os originais e manifesto do Drive para a estrutura descrita no README e execute a ingestão HDFS. Use o ID e os caminhos gerados **nessa execução**, não os IDs históricos citados como evidência.
4. **Silver:** execute `benchmarks/executar_silver.py --manifesto CAMINHO_DO_SEU_MANIFESTO_HDFS --repeticoes 1 --limite 14400`. O arquivo indicado deve ser o manifesto HDFS recém-gerado. 2014/1 é excluído por decisão documentada; a contagem observada foi 24.347.881 registros, abaixo do requisito de 50 milhões.
5. **Gold:** execute `benchmarks/executar_gold.py`. Ele seleciona a última Silver concluída localmente e cria catálogo, dimensões, fato, agregados e consultas. Para arquivos de outra localização, informe `--silver` explicitamente.
6. **Serviço:** configure suas contas/URIs de carga; execute `benchmarks/executar_servico.py` e `servico/publicar.py --pacote CAMINHO_DO_PACOTE`. Configure os leitores separados para o painel. A carga recusa sobrescrever um schema `dw` ocupado.
7. **Histórico completo do painel:** execute `benchmarks/executar_historico_painel.py` e `servico/publicar_historico.py --pacote CAMINHO_DO_PACOTE_HISTORICO`. No script de publicação, `MONGODB_PANEL_DATABASE` deve indicar o seu banco de serviço. Depois da validação, habilite `PAINEL_HISTORICO_COMPLETO=true` e inicie o painel.

Os comandos Python dessa lista devem ser precedidos por `.\.venv\Scripts\python.exe`. Os notebooks locais entregues usam a pasta do autor como exemplo: altere `RAIZ` para a raiz do seu clone antes de executá-los. A Parte 1 permanece em `notebooks/Etapa1.ipynb`, no Colab. A alternativa gerenciada de nuvem é opcional e tem dependências em `cloud/requirements.txt`; o caminho principal de reprodução é Docker.

Os dados, catálogos, IDs de execução, relatórios e pacotes serão recriados. Não reutilize snapshots incompletos nem concatene testes com a execução completa. As limitações do protocolo e o recorte da amostra dos bancos estão documentados no README e em `docs/comparacao_modelos_etapa4.md`.

## Conteúdo versionado

- `src/`, `spark/`, `hdfs/`, `benchmarks/*.py`, `servico/`, `supabase/`, `mongodb/`, `app/`, `cloud/`, `tools/`, `tests/`.
- Notebooks, dependências, Compose, SQL e dicionário da Gold.
- Recursos dos mapas, diagrama e PDFs das exigências citados na documentação.
- Documentação, dicionário e metodologias em `reports/*.md`, `benchmarks/resultados.csv` e métricas compactas de avaliação.

Para atualizar as cópias de métricas depois de novas execuções: `python tools/preparar_evidencias.py`. O script não copia os dados da ANP ou logs completos. `.env.example` deve permanecer apenas com placeholders.
