# Evidências de avaliação

Cópias compactas de métricas medidas durante o projeto. Não contêm Bronze/Silver/Gold, credenciais, URIs de conexão, event logs Spark ou registros de preços.

Os diretórios mantêm o tipo do processo e o ID histórico para relacionar a evidência a `benchmarks/resultados.csv`. Os resumos são filtrados; as séries JSONL guardam somente tempo, CPU e RAM. Um status `executando` em cópia histórica descreve o instante da captura, não um processo ativo no computador do avaliador.

O painel utiliza essas cópias quando os relatórios locais não existem. Relatórios recém-gerados localmente têm prioridade. Para atualizar: `python tools/preparar_evidencias.py`. As medições mantêm suas limitações originais (amostragem de recursos, rede, cache, número de repetições e recorte).
