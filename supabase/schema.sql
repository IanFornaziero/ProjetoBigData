CREATE SCHEMA IF NOT EXISTS dw;

REVOKE ALL ON SCHEMA dw FROM PUBLIC;

CREATE TABLE dw.dim_endereco (
"id_endr" bigint PRIMARY KEY,
"logradouro" text,
"num_rua" text,
"bairro" text,
"complemento" text
);

ALTER TABLE dw.dim_endereco ENABLE ROW LEVEL SECURITY;

CREATE TABLE dw.dim_localidade (
"id_local" bigint PRIMARY KEY,
"regiao" text,
"estado" text,
"municipio" text,
"fk_endr" bigint NOT NULL REFERENCES dw.dim_endereco(id_endr)
);

ALTER TABLE dw.dim_localidade ENABLE ROW LEVEL SECURITY;

CREATE TABLE dw.dim_combustivel (
"id_combustivel" bigint PRIMARY KEY,
"nome_combustivel" text,
"unidade_medida" text
);

ALTER TABLE dw.dim_combustivel ENABLE ROW LEVEL SECURITY;

CREATE TABLE dw.dim_revenda (
"id_revenda" bigint PRIMARY KEY,
"cnpj_revenda" text,
"nome_revenda" text
);

ALTER TABLE dw.dim_revenda ENABLE ROW LEVEL SECURITY;

CREATE TABLE dw.dim_bandeira (
"id_bandeira" bigint PRIMARY KEY,
"nome_bandeira" text
);

ALTER TABLE dw.dim_bandeira ENABLE ROW LEVEL SECURITY;

CREATE TABLE dw.dim_tempo (
"id_tempo" bigint PRIMARY KEY,
"data" date,
"ano" smallint,
"mes" smallint,
"dia" smallint,
"semestre" smallint
);

ALTER TABLE dw.dim_tempo ENABLE ROW LEVEL SECURITY;

CREATE TABLE dw.fato_preco_combustivel (
"id_preco" bigint PRIMARY KEY,
"preco_compra" numeric(18,4),
"preco_venda" numeric(18,4),
"data_coleta" date,
"fk_combustivel" bigint NOT NULL REFERENCES dw.dim_combustivel(id_combustivel),
"fk_local" bigint NOT NULL REFERENCES dw.dim_localidade(id_local),
"fk_revenda" bigint NOT NULL REFERENCES dw.dim_revenda(id_revenda),
"fk_bandeira" bigint NOT NULL REFERENCES dw.dim_bandeira(id_bandeira),
"fk_tempo" bigint NOT NULL REFERENCES dw.dim_tempo(id_tempo),
"semestre_origem" integer,
"arquivo_origem" text,
"registro_invalido" boolean,
"duplicado_excedente" boolean,
"outlier_preco_iqr" boolean,
"quantidade_observacoes" bigint,
"elegivel_preco" boolean,
"acrescimo_compra_venda_pct" double precision,
"ano_origem" integer
);

ALTER TABLE dw.fato_preco_combustivel ENABLE ROW LEVEL SECURITY;

CREATE TABLE dw.agg_precos_uf_ano (
"ano" smallint,
"produto" text,
"unidade_de_medida" text,
"estado_sigla" text,
"observacoes" bigint,
"preco_medio" numeric(22,8),
"preco_minimo" numeric(18,4),
"preco_maximo" numeric(18,4)
);

ALTER TABLE dw.agg_precos_uf_ano ENABLE ROW LEVEL SECURITY;

CREATE TABLE dw.agg_precos_mensais (
"competencia" date,
"produto" text,
"unidade_de_medida" text,
"estado_sigla" text,
"observacoes" bigint,
"preco_medio" numeric(22,8),
"preco_minimo" numeric(18,4),
"preco_maximo" numeric(18,4)
);

ALTER TABLE dw.agg_precos_mensais ENABLE ROW LEVEL SECURITY;

CREATE TABLE dw.agg_precos_bandeira (
"ano" smallint,
"produto" text,
"unidade_de_medida" text,
"estado_sigla" text,
"bandeira" text,
"observacoes" bigint,
"preco_medio" numeric(22,8),
"preco_minimo" numeric(18,4),
"preco_maximo" numeric(18,4)
);

ALTER TABLE dw.agg_precos_bandeira ENABLE ROW LEVEL SECURITY;

DO $$ BEGIN IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname='anp_leitura') THEN CREATE ROLE anp_leitura NOLOGIN; END IF; END $$;

GRANT USAGE ON SCHEMA dw TO anp_leitura;

GRANT SELECT ON ALL TABLES IN SCHEMA dw TO anp_leitura;

CREATE POLICY leitura_painel ON dw.dim_endereco FOR SELECT TO anp_leitura USING (true);

CREATE POLICY leitura_painel ON dw.dim_localidade FOR SELECT TO anp_leitura USING (true);

CREATE POLICY leitura_painel ON dw.dim_combustivel FOR SELECT TO anp_leitura USING (true);

CREATE POLICY leitura_painel ON dw.dim_revenda FOR SELECT TO anp_leitura USING (true);

CREATE POLICY leitura_painel ON dw.dim_bandeira FOR SELECT TO anp_leitura USING (true);

CREATE POLICY leitura_painel ON dw.dim_tempo FOR SELECT TO anp_leitura USING (true);

CREATE POLICY leitura_painel ON dw.fato_preco_combustivel FOR SELECT TO anp_leitura USING (true);

CREATE POLICY leitura_painel ON dw.agg_precos_uf_ano FOR SELECT TO anp_leitura USING (true);

CREATE POLICY leitura_painel ON dw.agg_precos_mensais FOR SELECT TO anp_leitura USING (true);

CREATE POLICY leitura_painel ON dw.agg_precos_bandeira FOR SELECT TO anp_leitura USING (true);