# Painel Streamlit — etapa 5

O painel usa **somente conexões de leitura** com Supabase e Atlas. Os dados analíticos vêm dos bancos: os filtros entram no WHERE ou no $match antes de agregar. O modo histórico consulta resumos de toda a Gold de 2004–2025; o boxplot usa quartis exatos calculados no Spark. Datas, decimais e unidades são normalizados para comparação. Consulte [os ajustes dos mapas, referências e histórico](ATUALIZACOES_HISTORICO.md).

## Deploy no Streamlit Community Cloud

O conteúdo permitido pelo `.gitignore` é suficiente para hospedar o painel: código de `app/`, mapas em `app/assets/`, `app/requirements.txt`, `benchmarks/resultados.csv` e métricas em `benchmarks/evidencias/`. Os dados Bronze/Silver/Gold continuam fora do Git; o painel consulta os dados já publicados no Supabase e no Atlas.

1. Envie o projeto para um repositório GitHub e conecte-o no Streamlit Community Cloud.
2. Em **Create app**, escolha repositório e branch. Em **Main file path**, informe `app/streamlit_app.py`.
3. Em **Advanced settings → Secrets**, copie o conteúdo do seu `.streamlit/secrets.toml` local. Esse arquivo já contém somente as conexões de leitura; não o envie para o GitHub. Alternativamente, preencha o modelo abaixo com seus valores reais diretamente na plataforma.
4. Escolha uma versão Python compatível com as dependências (o projeto foi validado localmente em Python 3.13) e faça o deploy. O Cloud encontra `app/requirements.txt` junto ao arquivo principal, com prioridade sobre o requirements da raiz.

```toml
SUPABASE_READONLY_DB_URL = "postgresql://USUARIO:SENHA@HOST:PORTA/postgres"
MONGODB_READONLY_URI = "mongodb+srv://USUARIO:SENHA@CLUSTER/"
MONGODB_DATABASE = "NOME_DO_BANCO_PUBLICADO"
HISTORICO_COMPLETO = true
```

Use `HISTORICO_COMPLETO = true` somente com as tabelas/coleções `painel_*` publicadas nos dois bancos. No Cloud, o nome é `MONGODB_DATABASE`, não `MONGODB_PANEL_DATABASE`, e o indicador é `HISTORICO_COMPLETO`, não a variável local `PAINEL_HISTORICO_COMPLETO`. Não há necessidade de executar `app/iniciar.py`, usar ngrok, enviar `.env` ou deixar Docker/computador ligados. Os bancos remotos precisam estar disponíveis e permitir conexões do novo ambiente; acesso funcionando no computador local não valida o acesso a partir da nuvem.

Sem secrets, a página Desempenho funciona com as métricas históricas versionadas. Os logs de novas consultas são gravados no disco temporário da hospedagem; não são enviados de volta ao GitHub nem devem ser considerados persistentes. O deploy real e a conectividade a partir do Cloud ainda precisam ser validados após a criação do app.

Referências oficiais: [deploy](https://docs.streamlit.io/deploy/streamlit-community-cloud/deploy-your-app/deploy), [dependências](https://docs.streamlit.io/deploy/streamlit-community-cloud/deploy-your-app/app-dependencies) e [secrets](https://docs.streamlit.io/deploy/streamlit-community-cloud/deploy-your-app/secrets-management).

### Supabase funciona localmente, mas falha no Cloud

Uma conexão direta (`db.<PROJETO>.supabase.co:5432`) pode depender de IPv6. Se o erro no Cloud indicar rede inacessível, DNS ou timeout, confira no Supabase **Connect → Session pooler**: esse modo permite IPv4 e usa host de pooler e porta 5432. Copie o host exato mostrado no projeto; não basta trocar a porta.

Para preservar o acesso de leitura do painel, use o usuário `anp_painel.<REFERENCIA_DO_PROJETO>` com a senha do próprio `anp_painel`, em vez de substituir pelo usuário administrador do exemplo do Supabase. Atualize somente `SUPABASE_READONLY_DB_URL` nos Secrets do Streamlit e reinicie o app. Além de URI PostgreSQL, o psycopg aceita o formato de parâmetros abaixo:

```toml
SUPABASE_READONLY_DB_URL = "host=HOST_EXATO_DO_SESSION_POOLER port=5432 dbname=postgres user=anp_painel.REFERENCIA_DO_PROJETO password=SENHA_DO_LEITOR sslmode=require"
```

O exemplo pressupõe senha sem espaços/aspas; outros valores precisam do escape próprio do libpq, ou de codificação percentual ao usar uma URI. Se houver falha de autenticação, confira usuário/senha do leitor e referência do projeto. Se houver erro de tabela ausente/permissão, a conexão já foi estabelecida: confira o projeto, as tabelas publicadas e os privilégios do leitor. Não é possível confirmar a causa apenas pela classe genérica `OperationalError`; a compatibilidade IPv4/IPv6 é uma hipótese a verificar a partir do erro da hospedagem.

Referência: [conexões diretas e Session pooler no Supabase](https://supabase.com/docs/guides/database/connecting-to-postgres).

## Iniciar

Na raiz do projeto, usando o Python com dependências instaladas:

```powershell
python -m pip install -r app/requirements.txt
python app/iniciar.py --ngrok
```

Sem túnel, use `python app/iniciar.py`, disponível apenas em `http://localhost:8501`. O Docker **não precisa estar ligado** para consultar o painel: os bancos já estão na nuvem. Os recursos dos mapas e as métricas compactas em `benchmarks/evidencias/` acompanham o repositório; os relatórios operacionais completos ficam somente no ambiente que os gerou.

Para avaliar somente o desempenho em um clone sem dados e sem credenciais, use `python -m streamlit run app/streamlit_app.py`. Sem secrets, o app abre na página **Desempenho** com as evidências históricas versionadas; registros novos em `reports/parte2` prevalecem sobre as cópias de mesmo ID. Consulte o [guia de execução do professor](../docs/EXECUCAO_PROFESSOR.md) para instalar as dependências e reproduzir as demais etapas.

O iniciador lê `.env`, grava somente as duas conexões de leitura e o banco Atlas em `.streamlit/secrets.toml` ignorado, e o app lê essas conexões por `st.secrets`. Os nomes são `SUPABASE_READONLY_DB_URL`, `MONGODB_READONLY_URI`, `MONGODB_DATABASE`; o banco do painel pode ser sobrescrito com `MONGODB_PANEL_DATABASE` no `.env`. Conexões de carga e token ngrok não são enviados ao secrets do app. O token pode ser `NGROK_AUTHTOKEN` ou `ngrok_authtoken`; se foi copiado como `ngrok config add-authtoken ...`, o iniciador extrai apenas o valor necessário, sem imprimi-lo.

O endereço público aparece no terminal e em `reports/parte2/painel/ID/resumo.json`. O link é temporário e depende do computador/processo/túnel ativos. O serviço ngrok pode apresentar sua tela de visita inicial no plano gratuito. Para encerrar de forma auditável em outro terminal:

```powershell
python app/parar.py
```

Se iniciado no terminal em primeiro plano, Ctrl+C também encerra. Não reinicie outro processo na mesma porta enquanto houver painel ativo; confira o relatório ou use `--porta 8502`. Nunca é necessário expor HDFS, MongoDB local ou o Docker à internet: o túnel publica apenas o Streamlit.

## Navegação e metodologia

Há três páginas: **Visão geral**, **Análises** e **Desempenho**, com seletor Supabase/MongoDB Atlas. No modo histórico, filtros de período cobrem 2004–2025, além de estados, combustíveis, unidade e estado/ano de destaque. Todas as consultas restringem período/UF/produto/unidade no banco. O mapa escolhe ano/combustível dentro de um resultado anual já filtrado/agregado. O mínimo de observações agora é **1 por padrão**, ajustável na barra lateral; a contagem aparece nos gráficos. Assim, um grupo pequeno não é omitido pelo antigo limiar 30.

As dez visualizações combinadas foram implementadas: aumento da média das UFs em painel fixo; etanol versus gasolina; mapa de preços; mapa de variação anual; duas barras de bandeiras; acréscimo sobre compra; crescimento de registros; boxplot de gasolina; evolução mensal com maiores altas/quedas; qualidade antes/depois. A visualização 11 mostra quantas UFs têm grupos suficientes por ano/produto, ajudando a interpretar o painel fixo.

Preços são nominais. A média nacional é simples entre médias estaduais, restrita às UFs com cobertura em todos os anos selecionados, e muda de interpretação quando o usuário seleciona só algumas UFs. A variação contra o **ano anterior** é a opção principal; a comparação contra o **ano inicial** permanece no seletor. A comparação etanol/gasolina requer ambos e unidade litro. Compra/venda usa pares válidos de 2018 até agosto/2020, respeitando o período selecionado; não é lucro. Outliers não são removidos. Anos/meses não consecutivos não geram variação artificial. Não se mistura m³ e litro. O crescimento mede quantidade de observações da pesquisa, não tamanho do mercado.

O painel histórico usa os **resumos da Gold completa de 24.347.881 registros**, em tabelas/coleções `painel_*`. A antiga amostra de 70.488 fatos continua preservada para auditoria e comparação da etapa 4. Os gráficos de preços usam registros elegíveis, e os de qualidade/volume conservam as contagens de entrada conforme os filtros. 2014 contém apenas o segundo semestre; essa lacuna é explicitada. A segunda fonte permanece omitida por decisão do autor.

Conexões são reutilizadas com `st.cache_resource`, resultados com `st.cache_data(ttl=300)`, opções com TTL 900. As telas mostram fonte, tempo da consulta original e atendimento/cache; uma resposta em cache não é medida como nova execução de banco. Nenhuma credencial ou conexão de carga aparece na interface. Timeout de consulta é 20 s; indisponibilidade mostra apenas a classe da falha, sem strings de conexão.

## Desempenho

No gráfico de duração/status, o eixo horizontal mostra **Execução 1 a N**, em ordem cronológica das execuções exibidas. A data/ID original continua no hover para localizar o relatório correspondente; os identificadores e registros do CSV não são modificados.

O seletor de CPU/RAM usa nomes do processo, numerados cronologicamente dentro de cada tipo: `limpeza_dados_spark 1`, `criacao_gold_spark 1`, `preparacao_carga_bancos 1`, `carga_bancos 1`, `preparacao_historico_spark 1`, `carga_historico_bancos 1` e `funcionamento_painel 1`. Verificações de conexão são identificadas separadamente como `verificacao_conexoes`. Cada opção tem nota explicativa e status; caminhos ficam internos. O mesmo nome aparece no hover do gráfico de duração para relacionar as duas visualizações.

São seis visualizações: duração/status das execuções; CPU no tempo; RAM no tempo; tamanho por representação; latência exploratória de consultas equivalentes; mediana de tempo por quantidade de observações em escala log. O CSV central e relatórios preservam falhas/timeouts. A última comparação usa `python benchmarks/painel.py`: PostgreSQL/Mongo, duas consultas, dois recortes, cinco repetições válidas e um aquecimento, ordem alternada e nenhuma chamada ao cache Streamlit. Registra mediana e desvio-padrão, sem esvaziar cache do servidor/SO. Rede faz parte do tempo cliente.

**Pendências do protocolo completo do PDF:** speedup por número de executores, comparação controlada Silver × Gold e comparação Spark × bancos no mesmo experimento. O painel explicita a ausência dessas séries; não fabrica curvas. Tamanhos incluem organização física e índices diferentes; os tempos de carga incluem validação. CPU/RAM da publicação são do cliente, enquanto jobs Spark medem contêineres; não há medição de CPU remota do Supabase/Atlas.

O iniciador salva status, URL, log e série CPU/RSS do Streamlit em `reports/parte2/painel/ID/`. Essas métricas são do processo local do app, não dos navegadores nem dos servidores remotos. Duas tentativas de túnel com token em formato de comando ficaram registradas como falha; o iniciador agora aceita esse formato. O ngrok foi validado por HTTP 200 e o painel por AppTest com os dois bancos.

Cada consulta sem cache também registra sucesso/falha, fonte, filtros, duração, CPU do processo e RSS amostrada no início/fim em `reports/parte2/consultas_painel/DATA.jsonl`. Resultados em cache não são registrados como novas consultas ao banco. Essas amostras locais não substituem métricas do servidor ou medições isoladas de sessões concorrentes.

Referências: [cache Streamlit](https://docs.streamlit.io/develop/concepts/architecture/caching), [secrets.toml](https://docs.streamlit.io/develop/api-reference/connections/secrets.toml), [SDK oficial ngrok](https://ngrok.github.io/ngrok-python/). A geometria das 27 UFs em `assets/ufs.geojson` foi reaproveitada do arquivo usado na Parte 1, com códigos de UF em `properties.codarea`.
