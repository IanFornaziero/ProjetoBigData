"""Etapa 3: tratamento dos dados coletados da ANP -> Parquet silver."""
from __future__ import annotations

import argparse
import json
import logging
import re
import tempfile
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb

from src.analise import carregar_manifesto, identificador, literal, UFS

RAIZ_PADRAO = "/content/drive/MyDrive/Projeto_BigData"
LOG = logging.getLogger("silver_anp")


def snake(texto):
    texto = ''.join(c for c in unicodedata.normalize('NFKD', texto) if not unicodedata.combining(c))
    return re.sub(r'[^a-z0-9]+', '_', texto.lower()).strip('_')


def executar_tratamento(raiz=RAIZ_PADRAO, manifesto=None, memoria="2GB",
                        data_referencia=None, pasta_temporaria=None):
    raiz = Path(raiz).resolve()
    manifesto, arquivos = carregar_manifesto(raiz, manifesto)
    referencia = (str(data_referencia) if data_referencia else
                  datetime.now(ZoneInfo("America/Sao_Paulo")).date().isoformat())
    # Execuções isoladas: não sobrescreve nem concatena snapshots anteriores.
    instante = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    saida = raiz / "data/silver/anp" / instante
    relatorios = raiz / "reports/tratamento" / instante
    relatorios.mkdir(parents=True, exist_ok=True)
    logs = []
    resumo = {"status": "iniciado", "manifesto": str(manifesto), "data_referencia": referencia,
              "duckdb": duckdb.__version__, "saida": str(saida), "relatorios": str(relatorios)}

    def salvar_resumo():
        (relatorios / "resumo.json").write_text(json.dumps(resumo, ensure_ascii=False, indent=2), encoding="utf-8")

    salvar_resumo()
    with tempfile.TemporaryDirectory(dir=pasta_temporaria, prefix="anp_silver_") as temporario:
        with duckdb.connect(str(Path(temporario) / "silver.duckdb")) as con:
            con.execute("SET memory_limit = " + literal(memoria))
            con.execute("SET threads=2")
            con.execute("SET preserve_insertion_order=false")
            con.execute("SET temp_directory = " + literal(Path(temporario).as_posix() + "/spill"))
            con.execute("CREATE TABLE fontes(filename VARCHAR, ano_origem SMALLINT, semestre_origem TINYINT)")
            con.executemany("INSERT INTO fontes VALUES(?,?,?)", arquivos)
            lista = '[' + ','.join(literal(a[0]) for a in arquivos) + ']'
            con.execute(f"CREATE VIEW bruto AS SELECT * FROM read_parquet({lista},union_by_name=true,hive_partitioning=false,filename=true)")
            cols = [r[0] for r in con.execute("DESCRIBE bruto").fetchall()]
            originais = [c for c in cols if not c.startswith('_bronze_') and c != 'filename']
            aliases = {"cnpj_da_revenda": "cnpj_revenda", "data_da_coleta": "data_coleta"}
            nomes = {c: aliases.get(snake(c), snake(c)) for c in originais}
            if len(set(nomes.values())) != len(nomes):
                raise ValueError("Colunas diferentes virariam o mesmo nome; revise o layout.")
            obrigatorias = {"estado_sigla", "municipio", "produto", "data_coleta", "valor_de_venda", "unidade_de_medida"}
            if obrigatorias - set(nomes.values()):
                raise ValueError(f"Colunas obrigatórias ausentes: {obrigatorias-set(nomes.values())}")
            selecao = []
            upper_cols = {"estado_sigla", "regiao_sigla", "municipio", "produto", "bandeira"}
            for original, nome in nomes.items():
                expr = f"CAST(b.{identificador(original)} AS VARCHAR)"
                # Nulls sem imputação e sem alterar CNPJ/CEP para numéricos.
                expr = f"CASE WHEN upper(trim({expr})) IN ('','NA','N/A','NULL','NAN','NONE') THEN NULL ELSE trim({expr}) END"
                if nome in upper_cols:
                    expr = f"upper({expr})"
                selecao.append(f"{expr} AS {identificador(nome)}")
            controle = "b._bronze_registro" if "_bronze_registro" in cols else "NULL::BIGINT"
            estrutura = "coalesce(b._bronze_erro_estrutura,'')<>''" if "_bronze_erro_estrutura" in cols else "false"
            extras = ", b._bronze_campos_excedentes AS campos_excedentes" if "_bronze_campos_excedentes" in cols else ""
            particao = ','.join('b.' + identificador(c) for c in originais)
            if "_bronze_campos_excedentes" in cols:
                particao += ',b._bronze_campos_excedentes'
            LOG.info("Padronizando campos e marcando duplicados exatos.")
            con.execute(f"""CREATE TABLE padrao AS SELECT {','.join(selecao)},
                f.ano_origem,f.semestre_origem,b.filename AS arquivo_origem,
                {controle} AS registro_origem,{estrutura} AS estrutura_irregular,
                row_number() OVER(PARTITION BY f.ano_origem,{particao}
                    ORDER BY b.filename,{controle}) > 1 AS duplicado_excedente {extras}
                FROM bruto b JOIN fontes f USING(filename)""")
            if "valor_de_compra" not in nomes.values():
                con.execute("ALTER TABLE padrao ADD COLUMN valor_de_compra VARCHAR")
            if "regiao_sigla" not in nomes.values():
                con.execute("ALTER TABLE padrao ADD COLUMN regiao_sigla VARCHAR")
            con.execute("""CREATE TABLE tipado AS SELECT * EXCLUDE(data_coleta,valor_de_venda,valor_de_compra),
                data_coleta AS data_coleta_original,valor_de_venda AS valor_de_venda_original,
                valor_de_compra AS valor_de_compra_original,
                CASE WHEN regexp_full_match(data_coleta,'[0-9]{2}/[0-9]{2}/[0-9]{4}')
                  THEN CAST(try_strptime(data_coleta,'%d/%m/%Y') AS DATE) END AS data_coleta,
                CASE WHEN regexp_full_match(valor_de_venda,'[+-]?[0-9]+([,.][0-9]{1,4})?')
                  THEN try_cast(replace(valor_de_venda,',','.') AS DECIMAL(18,4)) END AS valor_de_venda,
                CASE WHEN regexp_full_match(valor_de_compra,'[+-]?[0-9]+([,.][0-9]{1,4})?')
                  THEN try_cast(replace(valor_de_compra,',','.') AS DECIMAL(18,4)) END AS valor_de_compra
                FROM padrao""")
            regioes = {"N": "AC AP AM PA RO RR TO", "NE": "AL BA CE MA PB PE PI RN SE",
                       "CO": "DF GO MT MS", "SE": "ES MG RJ SP", "S": "PR RS SC"}
            regioes_nome = {"N":"NORTE","NE":"NORDESTE","CO":"CENTRO-OESTE","SE":"SUDESTE","S":"SUL"}
            con.execute("CREATE TABLE regioes(estado_sigla VARCHAR,regiao_calculada VARCHAR,regiao_nome VARCHAR)")
            con.executemany("INSERT INTO regioes VALUES(?,?,?)", [(u,r,regioes_nome[r]) for r,ufs in regioes.items() for u in ufs.split()])
            con.execute(f"""CREATE TABLE avaliado AS SELECT t.*,
                r.regiao_calculada,r.regiao_nome,
                (t.regiao_sigla IS NOT NULL AND t.regiao_sigla<>r.regiao_calculada) AS regiao_inconsistente,
                t.data_coleta_original IS NOT NULL AND t.data_coleta IS NULL AS data_invalida,
                coalesce(t.data_coleta>DATE {literal(referencia)},false) AS data_futura,
                coalesce(year(t.data_coleta)<>t.ano_origem,false) AS data_fora_ano_origem,
                coalesce((month(t.data_coleta)>6)::INTEGER+1<>t.semestre_origem,false) AS data_fora_semestre_origem,
                t.valor_de_venda_original IS NOT NULL AND (t.valor_de_venda IS NULL OR t.valor_de_venda<=0) AS preco_venda_invalido,
                t.valor_de_compra_original IS NOT NULL AND (t.valor_de_compra IS NULL OR t.valor_de_compra<=0) AS preco_compra_invalido,
                t.estado_sigla IS NULL OR t.estado_sigla NOT IN ({','.join(literal(u) for u in UFS)}) AS uf_invalida
                FROM tipado t LEFT JOIN regioes r USING(estado_sigla)""")
            # Null para tipos inválidos/não positivos; flags e bruto mantêm a rastreabilidade.
            con.execute(f"""CREATE TABLE validado AS SELECT * EXCLUDE(data_coleta,valor_de_venda,valor_de_compra),
                CASE WHEN data_invalida OR data_futura THEN NULL ELSE data_coleta END AS data_coleta,
                CASE WHEN preco_venda_invalido THEN NULL ELSE valor_de_venda END AS valor_de_venda,
                CASE WHEN preco_compra_invalido THEN NULL ELSE valor_de_compra END AS valor_de_compra,
                (data_invalida OR data_futura OR uf_invalida OR estrutura_irregular
                  OR data_fora_ano_origem OR data_fora_semestre_origem OR preco_venda_invalido
                  OR data_coleta IS NULL OR valor_de_venda IS NULL OR produto IS NULL OR unidade_de_medida IS NULL) AS registro_invalido,
                CASE WHEN data_coleta IS NULL OR data_invalida OR data_futura THEN ano_origem
                     ELSE year(data_coleta)::SMALLINT END AS ano,
                CASE WHEN data_coleta IS NULL OR data_invalida OR data_futura THEN NULL
                     ELSE month(data_coleta)::TINYINT END AS mes
                FROM avaliado""")
            con.execute("""CREATE TABLE limites AS SELECT ano,produto,estado_sigla,unidade_de_medida,
                count(*) AS n,quantile_cont(valor_de_venda,0.25) AS q1,quantile_cont(valor_de_venda,0.75) AS q3
                FROM validado WHERE NOT registro_invalido AND NOT duplicado_excedente
                GROUP BY ALL""")
            con.execute("""CREATE TABLE silver AS SELECT v.*,
                coalesce(l.n>=30 AND l.q3>l.q1 AND NOT v.registro_invalido AND
                  (v.valor_de_venda<l.q1-1.5*(l.q3-l.q1) OR v.valor_de_venda>l.q3+1.5*(l.q3-l.q1)),false) AS outlier_preco_iqr,
                coalesce(v.estado_sigla,'UF_AUSENTE') AS uf_particao
                FROM validado v LEFT JOIN limites l USING(ano,produto,estado_sigla,unidade_de_medida)""")
            total = con.execute("SELECT count(*) FROM bruto").fetchone()[0]
            depois = con.execute("SELECT count(*) FROM silver").fetchone()[0]
            if total != depois:
                raise RuntimeError("O tratamento alterou a quantidade de registros.")

            def log(problema, decisao, justificativa, condicao):
                afetadas = con.execute("SELECT count(*) FROM silver WHERE " + condicao).fetchone()[0]
                logs.append({"problema":problema,"decisao":decisao,"justificativa":justificativa,
                             "linhas_antes":total,"linhas_depois":depois,"linhas_afetadas":afetadas})

            log("Nomes e tipos", "snake_case; DATE; DECIMAL(18,4); CNPJ/CEP VARCHAR", "Tipos adequados sem perder zeros dos identificadores", "true")
            for nome in nomes.values():
                log("Ausência: "+nome,"Manter NULL, sem imputação","Evita inventar valores; análises devem considerar cobertura", identificador(nome)+" IS NULL")
            for flag in ["duplicado_excedente","estrutura_irregular","data_invalida","data_futura","data_fora_ano_origem",
                         "data_fora_semestre_origem","preco_venda_invalido","preco_compra_invalido","uf_invalida","regiao_inconsistente"]:
                log(flag,"Marcar e manter registro; tipos inválidos ficam NULL", "Preserva auditoria; usar flags nas análises",flag)
            log("Outlier de preço","Marcar, sem remover/capar preço","IQR 1,5 por ano/produto/UF/unidade; n>=30 e IQR>0; extremo pode ser real","outlier_preco_iqr")
            log("Registro inválido","Manter com indicador registro_invalido","Filtros de uso ficam explícitos; nenhuma exclusão silenciosa","registro_invalido")
            import pandas as pd
            pd.DataFrame(logs).to_csv(relatorios / "log_limpeza.csv",index=False,encoding="utf-8-sig")
            tipos = con.execute("DESCRIBE silver").fetchdf()
            tipos.to_csv(relatorios / "tipos_silver.csv",index=False,encoding="utf-8-sig")
            LOG.info("Salvando silver particionada por ano e UF.")
            saida.parent.mkdir(parents=True, exist_ok=True)
            con.execute(f"COPY silver TO {literal(saida.as_posix())} (FORMAT PARQUET, PARTITION_BY(ano,uf_particao), COMPRESSION ZSTD)")
            con.execute(f"COPY limites TO {literal((relatorios/'limites_iqr.parquet').as_posix())} (FORMAT PARQUET)")
            resumo.update({"status":"concluido","linhas_antes":total,"linhas_depois":depois,
                           "mapeamento_colunas":nomes,"politica":"Manter registros com flags, sem imputar preços nem remover outliers"})
    salvar_resumo()
    ponteiro = raiz / "data/silver/anp/ultima_execucao.json"
    ponteiro.write_text(json.dumps(resumo,ensure_ascii=False,indent=2),encoding="utf-8")
    return resumo


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--raiz',default=RAIZ_PADRAO)
    parser.add_argument('--manifesto')
    parser.add_argument('--memoria',default='2GB')
    parser.add_argument('--data-referencia')
    print(json.dumps(executar_tratamento(**vars(parser.parse_args())),ensure_ascii=False,indent=2))
