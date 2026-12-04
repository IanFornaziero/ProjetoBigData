-- consulta 01
WITH painel AS (SELECT produto, unidade_de_medida, estado_sigla FROM dw.agg_precos_uf_ano WHERE ano BETWEEN 2018 AND 2025 GROUP BY produto, unidade_de_medida, estado_sigla HAVING COUNT(DISTINCT ano) = 8), a AS (SELECT ano, produto, unidade_de_medida, AVG(preco_medio) AS preco_medio_nacional, COUNT(*) AS ufs_painel FROM dw.agg_precos_uf_ano JOIN painel USING (produto, unidade_de_medida, estado_sigla) WHERE ano BETWEEN 2018 AND 2025 GROUP BY ano, produto, unidade_de_medida), b AS (SELECT *, MAX(CASE WHEN ano = 2018 THEN preco_medio_nacional END) OVER (PARTITION BY produto, unidade_de_medida) AS preco_base FROM a) SELECT *, 100 * (CAST(preco_medio_nacional AS DOUBLE PRECISION) / NULLIF(NULLIF(preco_base, 0), 0) - 1) AS aumento_desde_base_pct FROM b;

-- consulta 02
WITH pares AS (SELECT e.ano, e.estado_sigla, e.preco_medio AS etanol, g.preco_medio AS gasolina FROM dw.agg_precos_uf_ano AS e JOIN dw.agg_precos_uf_ano AS g ON e.ano = g.ano AND e.estado_sigla = g.estado_sigla AND e.unidade_de_medida = g.unidade_de_medida WHERE e.produto = 'ETANOL' AND g.produto = 'GASOLINA' AND e.ano BETWEEN 2018 AND 2025), painel AS (SELECT estado_sigla FROM pares GROUP BY estado_sigla HAVING COUNT(DISTINCT ano) = 8) SELECT ano, AVG(etanol) AS media_etanol, AVG(gasolina) AS media_gasolina, COUNT(*) AS ufs_comparaveis, CAST(100 * (AVG(gasolina) - AVG(etanol)) AS DOUBLE PRECISION) / NULLIF(NULLIF(AVG(gasolina), 0), 0) AS etanol_mais_barato_pct FROM pares JOIN painel USING (estado_sigla) GROUP BY ano;

-- consulta 03
SELECT *, DENSE_RANK() OVER (PARTITION BY produto, unidade_de_medida ORDER BY preco_medio NULLS FIRST) AS ranking_preco FROM dw.agg_precos_uf_ano WHERE ano = 2025;

-- consulta 04
WITH a AS (SELECT *, LAG(ano) OVER w AS ano_anterior, LAG(preco_medio) OVER w AS preco_anterior FROM dw.agg_precos_uf_ano WHERE ano BETWEEN 2018 AND 2025 WINDOW w AS (PARTITION BY produto, unidade_de_medida, estado_sigla ORDER BY ano NULLS FIRST)) SELECT *, CASE WHEN ano = ano_anterior + 1 THEN 100 * (CAST(preco_medio AS DOUBLE PRECISION) / NULLIF(NULLIF(preco_anterior, 0), 0) - 1) END AS variacao_anual_pct FROM a;

-- consulta 05
SELECT * FROM dw.agg_precos_bandeira WHERE ano = 2025 AND estado_sigla = 'SP' AND produto IN ('GASOLINA', 'ETANOL');

-- consulta 06
SELECT produto, unidade_de_medida, bandeira, COUNT(*) AS pares_validos, AVG(preco_compra) AS compra_media, AVG(preco_venda) AS venda_media, 100 * (CAST(AVG(preco_venda) AS DOUBLE PRECISION) / NULLIF(NULLIF(AVG(preco_compra), 0), 0) - 1) AS acrescimo_sobre_compra_pct FROM dw.vw_validos WHERE estado_sigla = 'SP' AND data_coleta BETWEEN CAST('2018-01-01' AS DATE) AND CAST('2020-08-31' AS DATE) AND preco_compra > 0 GROUP BY produto, unidade_de_medida, bandeira HAVING COUNT(*) >= 30;

-- consulta 07
WITH a AS (SELECT ano_origem AS ano, COUNT(*) AS registros FROM dw.fato_preco_combustivel WHERE ano_origem BETWEEN 2018 AND 2025 GROUP BY ano_origem), b AS (SELECT *, LAG(ano) OVER (ORDER BY ano NULLS FIRST) AS ano_anterior, LAG(registros) OVER (ORDER BY ano NULLS FIRST) AS registros_anteriores FROM a) SELECT *, CASE WHEN ano = ano_anterior + 1 THEN 100 * (CAST(registros AS DOUBLE PRECISION) / NULLIF(NULLIF(registros_anteriores, 0), 0) - 1) END AS crescimento_registros_pct FROM b;

-- consulta 08
WITH q AS (SELECT estado_sigla, unidade_de_medida, COUNT(*) AS observacoes, PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY preco_venda) AS q1, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY preco_venda) AS mediana, PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY preco_venda) AS q3 FROM dw.vw_validos WHERE produto = 'GASOLINA' AND ano = 2025 GROUP BY estado_sigla, unidade_de_medida HAVING COUNT(*) >= 30) SELECT q.*, q3 - q1 AS iqr, MIN(CASE WHEN v.preco_venda >= q1 - 1.5 * (q3 - q1) THEN v.preco_venda END) AS limite_inferior, MAX(CASE WHEN v.preco_venda <= q3 + 1.5 * (q3 - q1) THEN v.preco_venda END) AS limite_superior FROM q JOIN dw.vw_validos AS v USING (estado_sigla, unidade_de_medida) WHERE v.produto = 'GASOLINA' AND v.ano = 2025 GROUP BY q.estado_sigla, q.unidade_de_medida, q.observacoes, q.q1, q.mediana, q.q3;

-- consulta 09
WITH a AS (SELECT *, LAG(competencia) OVER w AS mes_anterior, LAG(preco_medio) OVER w AS preco_anterior FROM dw.agg_precos_mensais WHERE estado_sigla = 'SP' AND EXTRACT(YEAR FROM CAST(competencia AS DATE)) BETWEEN 2018 AND 2025 WINDOW w AS (PARTITION BY produto, unidade_de_medida ORDER BY competencia NULLS FIRST)), b AS (SELECT *, CASE WHEN (mes_anterior + INTERVAL '1 month')::date = competencia THEN 100 * (CAST(preco_medio AS DOUBLE PRECISION) / NULLIF(NULLIF(preco_anterior, 0), 0) - 1) END AS variacao_mensal_pct FROM a) SELECT *, DENSE_RANK() OVER (PARTITION BY EXTRACT(YEAR FROM CAST(competencia AS DATE)), produto, unidade_de_medida ORDER BY variacao_mensal_pct DESC NULLS LAST) AS ordem_alta, DENSE_RANK() OVER (PARTITION BY EXTRACT(YEAR FROM CAST(competencia AS DATE)), produto, unidade_de_medida ORDER BY variacao_mensal_pct ASC) AS ordem_queda FROM b;

-- consulta 10
SELECT ano_origem AS ano, COUNT(*) AS total_bronze, SUM(CASE WHEN NOT registro_invalido THEN 1 ELSE 0 END) AS validos_apos_tratamento, SUM(CASE WHEN elegivel_preco THEN 1 ELSE 0 END) AS aptos_analise, CAST(100 * SUM(CASE WHEN elegivel_preco THEN 1 ELSE 0 END) AS DOUBLE PRECISION) / NULLIF(COUNT(*), 0) AS aptos_pct FROM dw.fato_preco_combustivel WHERE ano_origem BETWEEN 2018 AND 2025 GROUP BY ano_origem;