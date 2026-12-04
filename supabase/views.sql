CREATE VIEW dw.vw_precos WITH (security_invoker = true) AS
SELECT f.*,t.ano,t.mes,date_trunc('month',f.data_coleta)::date competencia,
 l.estado estado_sigla,l.municipio,l.regiao,c.nome_combustivel produto,c.unidade_medida unidade_de_medida,
 coalesce(b.nome_bandeira,'BANDEIRA NÃO INFORMADA') bandeira
FROM dw.fato_preco_combustivel f JOIN dw.dim_tempo t ON f.fk_tempo=t.id_tempo
JOIN dw.dim_localidade l ON f.fk_local=l.id_local
JOIN dw.dim_combustivel c ON f.fk_combustivel=c.id_combustivel
JOIN dw.dim_bandeira b ON f.fk_bandeira=b.id_bandeira;
CREATE VIEW dw.vw_validos WITH (security_invoker = true) AS SELECT * FROM dw.vw_precos WHERE elegivel_preco;
GRANT SELECT ON dw.vw_precos,dw.vw_validos TO anp_leitura;
