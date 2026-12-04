-- consulta 01: Aumento da média nacional (média das UFs em painel fixo).
WITH painel AS (
 SELECT produto,unidade_de_medida,estado_sigla FROM $db.agg_precos_uf_ano
 WHERE ano BETWEEN $inicio AND $fim GROUP BY produto,unidade_de_medida,estado_sigla
 HAVING count(DISTINCT ano)=$anos
), a AS (
 SELECT ano,produto,unidade_de_medida,avg(preco_medio) preco_medio_nacional,count(*) ufs_painel
 FROM $db.agg_precos_uf_ano JOIN painel USING(produto,unidade_de_medida,estado_sigla)
 WHERE ano BETWEEN $inicio AND $fim GROUP BY ano,produto,unidade_de_medida
), b AS (
 SELECT *,max(CASE WHEN ano=$inicio THEN preco_medio_nacional END)
 OVER(PARTITION BY produto,unidade_de_medida) preco_base FROM a
) SELECT *,100*(preco_medio_nacional/nullif(preco_base,0)-1) aumento_desde_base_pct FROM b;

-- consulta 02: Quanto o etanol é mais barato, usando gasolina como referência.
WITH pares AS (
 SELECT e.ano,e.estado_sigla,e.preco_medio etanol,g.preco_medio gasolina
 FROM $db.agg_precos_uf_ano e JOIN $db.agg_precos_uf_ano g
 ON e.ano=g.ano AND e.estado_sigla=g.estado_sigla AND e.unidade_de_medida=g.unidade_de_medida
 WHERE e.produto='ETANOL' AND g.produto='GASOLINA' AND e.ano BETWEEN $inicio AND $fim
), painel AS (SELECT estado_sigla FROM pares GROUP BY estado_sigla HAVING count(DISTINCT ano)=$anos)
SELECT ano,avg(etanol) media_etanol,avg(gasolina) media_gasolina,count(*) ufs_comparaveis,
 100*(avg(gasolina)-avg(etanol))/nullif(avg(gasolina),0) etanol_mais_barato_pct
FROM pares JOIN painel USING(estado_sigla) GROUP BY ano;

-- consulta 03: Preços por UF e combustível para mapa.
SELECT *,dense_rank() OVER(PARTITION BY produto,unidade_de_medida ORDER BY preco_medio) ranking_preco
FROM $db.agg_precos_uf_ano WHERE ano=$destaque;

-- consulta 04: Variação anual por UF, sem comparar anos não consecutivos.
WITH a AS (SELECT *,lag(ano) OVER w ano_anterior,lag(preco_medio) OVER w preco_anterior
 FROM $db.agg_precos_uf_ano WHERE ano BETWEEN $inicio AND $fim
 WINDOW w AS(PARTITION BY produto,unidade_de_medida,estado_sigla ORDER BY ano))
SELECT *,CASE WHEN ano=ano_anterior+1 THEN 100*(preco_medio/nullif(preco_anterior,0)-1) END variacao_anual_pct FROM a;

-- consulta 05: Gasolina/etanol por bandeira, SP/ano de destaque.
SELECT * FROM $db.agg_precos_bandeira WHERE ano=$destaque AND estado_sigla='$uf'
 AND produto IN ('GASOLINA','ETANOL');

-- consulta 06: Acréscimo sobre compra; pares válidos, SP, 2018 a agosto/2020.
SELECT produto,unidade_de_medida,bandeira,count(*) pares_validos,
 avg(preco_compra) compra_media,avg(preco_venda) venda_media,
 100*(avg(preco_venda)/nullif(avg(preco_compra),0)-1) acrescimo_sobre_compra_pct
FROM $db.vw_validos WHERE estado_sigla='$uf' AND data_coleta BETWEEN DATE '2018-01-01' AND DATE '2020-08-31'
 AND preco_compra>0 GROUP BY produto,unidade_de_medida,bandeira HAVING count(*) >= $minimo;

-- consulta 07: Crescimento dos registros da pesquisa, incluindo flags de qualidade.
WITH a AS (SELECT ano_origem ano,count(*) registros FROM $db.fato_preco_combustivel
 WHERE ano_origem BETWEEN $inicio AND $fim GROUP BY ano_origem),
b AS (SELECT *,lag(ano) OVER(ORDER BY ano) ano_anterior,lag(registros) OVER(ORDER BY ano) registros_anteriores FROM a)
SELECT *,CASE WHEN ano=ano_anterior+1 THEN 100*(registros/nullif(registros_anteriores,0)-1) END crescimento_registros_pct FROM b;

-- consulta 08: Estatísticas para boxplot da gasolina por UF.
WITH q AS (SELECT estado_sigla,unidade_de_medida,count(*) observacoes,
 percentile(preco_venda,0.25) q1,percentile(preco_venda,0.5) mediana,percentile(preco_venda,0.75) q3
 FROM $db.vw_validos WHERE produto='GASOLINA' AND ano=$destaque GROUP BY estado_sigla,unidade_de_medida
 HAVING count(*) >= $minimo)
SELECT q.*,q3-q1 iqr,
 min(CASE WHEN v.preco_venda>=q1-1.5*(q3-q1) THEN v.preco_venda END) limite_inferior,
 max(CASE WHEN v.preco_venda<=q3+1.5*(q3-q1) THEN v.preco_venda END) limite_superior
FROM q JOIN $db.vw_validos v USING(estado_sigla,unidade_de_medida)
WHERE v.produto='GASOLINA' AND v.ano=$destaque
GROUP BY q.estado_sigla,q.unidade_de_medida,q.observacoes,q.q1,q.mediana,q.q3;

-- consulta 09: Evolução mensal e variações; não atravessa lacunas de meses.
WITH a AS(SELECT *,lag(competencia) OVER w mes_anterior,lag(preco_medio) OVER w preco_anterior
 FROM $db.agg_precos_mensais WHERE estado_sigla='$uf' AND year(competencia) BETWEEN $inicio AND $fim
 WINDOW w AS(PARTITION BY produto,unidade_de_medida ORDER BY competencia)),
b AS(SELECT *,CASE WHEN add_months(mes_anterior,1)=competencia THEN 100*(preco_medio/nullif(preco_anterior,0)-1) END variacao_mensal_pct FROM a)
SELECT *,dense_rank() OVER(PARTITION BY year(competencia),produto,unidade_de_medida ORDER BY variacao_mensal_pct DESC NULLS LAST) ordem_alta,
 dense_rank() OVER(PARTITION BY year(competencia),produto,unidade_de_medida ORDER BY variacao_mensal_pct ASC NULLS LAST) ordem_queda FROM b;

-- consulta 10: Quantos registros ficaram aptos; mesmo universo de entrada.
SELECT ano_origem ano,count(*) total_bronze,
 sum(CASE WHEN NOT registro_invalido THEN 1 ELSE 0 END) validos_apos_tratamento,
 sum(CASE WHEN elegivel_preco THEN 1 ELSE 0 END) aptos_analise,
 100*sum(CASE WHEN elegivel_preco THEN 1 ELSE 0 END)/count(*) aptos_pct
FROM $db.fato_preco_combustivel WHERE ano_origem BETWEEN $inicio AND $fim GROUP BY ano_origem;
