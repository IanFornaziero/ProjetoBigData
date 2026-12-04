"""Diagnóstico da bronze ANP e rankings por UF, sem alterar os Parquets."""
from __future__ import annotations

import argparse
import json
import logging
import tempfile
from datetime import date, datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb

LOG = logging.getLogger("analise_anp")
UFS = "AC AL AP AM BA CE DF ES GO MA MT MS MG PA PB PR PE PI RJ RN RS RO RR SC SP SE TO".split()


def identificador(nome):
    return '"' + nome.replace('"', '""') + '"'


def literal(valor):
    return "'" + str(valor).replace("'", "''") + "'"


def ausente(expressao):
    return f"({expressao} IS NULL OR upper(trim({expressao})) IN ('', 'NA', 'N/A', 'NULL', 'NAN', 'NONE'))"


def carregar_manifesto(raiz, manifesto=None):
    meta = raiz / "data/bronze/anp/metadados"
    if manifesto is None:
        ultima = json.loads((meta / "ultima_execucao.json").read_text(encoding="utf-8"))
        pasta = Path(ultima["pasta"])
        if not pasta.is_dir():
            pasta = meta / "execucoes" / pasta.name
        manifesto = pasta / "manifesto.json"
    manifesto = Path(manifesto)
    recursos = json.loads(manifesto.read_text(encoding="utf-8"))
    recursos = [r for r in recursos if r.get("grupo") == "ca"]
    if not recursos or any(r.get("status") != "concluido" for r in recursos):
        raise ValueError("Use um manifesto com todos os recursos automotivos concluídos.")
    arquivos, vistos = [], set()
    for recurso in recursos:
        if not recurso.get("csvs"):
            raise ValueError("Recurso concluído sem CSVs no manifesto.")
        for item in recurso["csvs"]:
            caminho = Path(item["parquet_local"])
            if not caminho.is_file():
                caminho = (raiz / "data/bronze/anp/parquet/grupo=ca"
                           / f"ano={recurso['ano']}" / f"semestre={recurso['semestre']}"
                           / caminho.name)
            if not caminho.is_file():
                raise FileNotFoundError(caminho)
            caminho = caminho.resolve().as_posix()
            if caminho in vistos:
                raise ValueError(f"Parquet repetido no manifesto: {caminho}")
            vistos.add(caminho)
            arquivos.append((caminho, int(recurso["ano"]), int(recurso["semestre"])))
    return manifesto, arquivos


def executar_analise(raiz=".", manifesto=None, memoria="2GB", min_observacoes=30,
                     data_referencia=None, pasta_temporaria=None, limite_preco=None):
    """Retorna os caminhos das tabelas CSV/Parquet e do resumo JSON.

    Ano = partição declarada no manifesto, inclusive para datas inválidas.
    Rankings usam observações distintas com preço/data/UF válidos, por produto
    e unidade, sem ponderação por vendas. O limite de preço é apenas alerta.
    """
    if min_observacoes < 1 or (limite_preco is not None and limite_preco <= 0):
        raise ValueError("Mínimo de observações e limite de preço devem ser positivos.")
    referencia = (date.fromisoformat(str(data_referencia)) if data_referencia
                  else datetime.now(ZoneInfo("America/Sao_Paulo")).date())
    raiz = Path(raiz).resolve()
    caminho_manifesto, arquivos = carregar_manifesto(raiz, manifesto)
    instante = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    saida = raiz / "reports/analise" / instante
    saida.mkdir(parents=True, exist_ok=True)
    parametros = {
        "manifesto": str(caminho_manifesto), "data_referencia": str(referencia),
        "memoria": memoria, "min_observacoes_ranking": min_observacoes,
        "limite_preco_alerta": limite_preco, "duckdb": duckdb.__version__,
        "ano": "ano declarado no manifesto, não inferido de datas",
        "duplicados": "iguais em todos os campos originais + campos excedentes, dentro de cada ano; sem colunas de controle",
        "nulos": "null físico separado de vazio/espaços e marcadores NA,N/A,NULL,NAN,NONE; ausência = união",
        "ranking": "preço médio e mediana por ano, produto, unidade e UF; sem duplicados exatos, sem pesos por vendas",
        "precos": "vírgula ou ponto decimal; separadores de milhar não aceitos; valores <=0 inválidos",
        "idade": "não se aplica: a base ANP não possui coluna de idade",
    }
    tabelas = {}
    with tempfile.TemporaryDirectory(dir=pasta_temporaria, prefix="anp_analise_") as temporario:
        with duckdb.connect(str(Path(temporario) / "analise.duckdb")) as con:
            con.execute("SET memory_limit = " + literal(memoria))
            con.execute("SET threads = 2")
            con.execute("SET preserve_insertion_order = false")
            con.execute("SET temp_directory = " + literal(Path(temporario).as_posix() + "/spill"))
            con.execute("CREATE TABLE fontes (filename VARCHAR, ano INTEGER, semestre INTEGER)")
            con.executemany("INSERT INTO fontes VALUES (?, ?, ?)", arquivos)
            lista = "[" + ",".join(literal(a[0]) for a in arquivos) + "]"
            con.execute(f"CREATE VIEW bruto AS SELECT * FROM read_parquet({lista}, union_by_name=true, hive_partitioning=false, filename=true)")
            colunas = [r[0] for r in con.execute("DESCRIBE bruto").fetchall()
                       if not r[0].startswith("_bronze_") and r[0] != "filename"]
            obrigatorias = {"Estado - Sigla", "Produto", "Data da Coleta", "Valor de Venda", "Unidade de Medida"}
            if obrigatorias - set(colunas):
                raise ValueError(f"Faltam colunas: {sorted(obrigatorias - set(colunas))}")
            # GROUP BY exato, não hash aproximado; multiplicidade mantém as contagens brutas.
            extras = [r[0] for r in con.execute("DESCRIBE bruto").fetchall()
                      if r[0] == "_bronze_campos_excedentes"]
            campos = ", ".join("b." + identificador(c) for c in colunas + extras)
            LOG.info("Agrupando duplicados exatos; o DuckDB pode usar disco temporário.")
            con.execute(f"""CREATE TABLE grupos AS
                SELECT f.ano AS _ano, {campos}, count(*) AS _n
                FROM bruto b JOIN fontes f USING(filename)
                GROUP BY ALL""")
            # Strings originais permanecem intactas; estas são expressões de diagnóstico.
            d = identificador("Data da Coleta")
            p = identificador("Valor de Venda")
            uf = identificador("Estado - Sigla")
            produto = identificador("Produto")
            unidade = identificador("Unidade de Medida")
            preco_valido = f"regexp_full_match(trim({p}), '[+-]?[0-9]+([,.][0-9]+)?')"
            con.execute(f"""CREATE VIEW interpretado AS SELECT *,
                upper(trim({uf})) AS _uf,
                upper(trim({produto})) AS _produto,
                lower(trim({unidade})) AS _unidade,
                CASE WHEN regexp_full_match(trim({d}), '[0-9]{{2}}/[0-9]{{2}}/[0-9]{{4}}')
                     THEN CAST(try_strptime(trim({d}), '%d/%m/%Y') AS DATE) END AS _data,
                CASE WHEN {preco_valido} THEN try_cast(replace(trim({p}), ',', '.') AS DOUBLE) END AS _preco
                FROM grupos""")
            flags = {
                "data_ausente": ausente(d),
                "data_invalida": f"NOT {ausente(d)} AND _data IS NULL",
                "data_futura": f"_data > DATE {literal(referencia)}",
                "data_fora_ano_origem": "_data IS NOT NULL AND year(_data) <> _ano",
                "preco_venda_ausente": ausente(p),
                "preco_venda_nao_numerico": f"NOT {ausente(p)} AND (_preco IS NULL OR NOT isfinite(_preco))",
                "preco_venda_nao_positivo": "_preco <= 0",
                "uf_ausente": ausente(uf),
                "uf_invalida": f"NOT {ausente(uf)} AND _uf NOT IN ({','.join(literal(u) for u in UFS)})",
                "produto_ausente": ausente(produto),
                "unidade_ausente": ausente(unidade),
            }
            if limite_preco is not None:
                flags["preco_acima_limite_alerta"] = f"_preco > {float(limite_preco)}"
            if "Valor de Compra" in colunas:
                compra = identificador("Valor de Compra")
                numero = f"try_cast(replace(trim({compra}), ',', '.') AS DOUBLE)"
                flags["preco_compra_nao_numerico"] = (
                    f"NOT {ausente(compra)} AND (NOT regexp_full_match(trim({compra}), '[+-]?[0-9]+([,.][0-9]+)?')"
                    f" OR {numero} IS NULL OR NOT isfinite({numero}))")
                flags["preco_compra_nao_positivo"] = f"NOT {ausente(compra)} AND {numero} <= 0"
            expressoes = ",".join(f"coalesce(({expr}), false) AS {identificador(nome)}" for nome, expr in flags.items())
            con.execute(f"CREATE VIEW diagnostico AS SELECT *, {expressoes} FROM interpretado")

            def exportar(nome, sql):
                # Apenas resultados agregados/amostras limitadas chegam ao pandas.
                frame = con.execute(sql).fetchdf()
                csv_path, parquet_path = saida / f"{nome}.csv", saida / f"{nome}.parquet"
                frame.to_csv(csv_path, index=False, encoding="utf-8-sig")
                frame.to_parquet(parquet_path, index=False)
                tabelas[nome] = str(csv_path)
                return frame

            duplicados = exportar("duplicados_por_ano", """SELECT _ano AS ano, sum(_n) AS registros,
                count(*) AS registros_distintos, sum(_n-1) AS duplicados_excedentes,
                100.0*sum(_n-1)/sum(_n) AS percentual_duplicados,
                sum(CASE WHEN _n>1 THEN _n ELSE 0 END) AS registros_em_grupos_duplicados,
                100.0*sum(CASE WHEN _n>1 THEN _n ELSE 0 END)/sum(_n) AS percentual_envolvidos
                FROM grupos GROUP BY _ano ORDER BY _ano""")
            nulos_sql = []
            for coluna in colunas:
                c = identificador(coluna)
                nulos_sql.append(f"""SELECT _ano AS ano, {literal(coluna)} AS coluna, sum(_n) AS registros,
                    sum(CASE WHEN {c} IS NULL THEN _n ELSE 0 END) AS nulos_fisicos,
                    sum(CASE WHEN {c} IS NOT NULL AND trim({c})='' THEN _n ELSE 0 END) AS vazios_ou_espacos,
                    sum(CASE WHEN {c} IS NOT NULL AND upper(trim({c})) IN ('NA','N/A','NULL','NAN','NONE') THEN _n ELSE 0 END) AS marcadores,
                    sum(CASE WHEN {ausente(c)} THEN _n ELSE 0 END) AS ausentes_total,
                    100.0*sum(CASE WHEN {c} IS NULL THEN _n ELSE 0 END)/sum(_n) AS percentual_nulos_fisicos,
                    100.0*sum(CASE WHEN {ausente(c)} THEN _n ELSE 0 END)/sum(_n) AS percentual_ausentes
                    FROM grupos GROUP BY _ano""")
            exportar("nulos_por_ano", " UNION ALL ".join(nulos_sql) + " ORDER BY ano,coluna")
            uniao = " OR ".join(identificador(n) for n in flags)
            exp_flags = ",".join(f"sum(CASE WHEN {identificador(n)} THEN _n ELSE 0 END) AS {identificador(n)}" for n in flags)
            exportar("qualidade_por_ano", f"""SELECT _ano AS ano, sum(_n) AS registros, {exp_flags},
                sum(CASE WHEN {uniao} THEN _n ELSE 0 END) AS registros_com_alerta,
                100.0*sum(CASE WHEN {uniao} THEN _n ELSE 0 END)/sum(_n) AS percentual_com_alerta
                FROM diagnostico GROUP BY _ano ORDER BY _ano""")
            # Formato longo: denominador explícito para cada regra e ano.
            exportar("invalidos_por_ano", " UNION ALL ".join(
                f"SELECT _ano AS ano,{literal(n)} AS regra,sum(_n) AS registros,"
                f"sum(CASE WHEN {identificador(n)} THEN _n ELSE 0 END) AS ocorrencias,"
                f"100.0*sum(CASE WHEN {identificador(n)} THEN _n ELSE 0 END)/sum(_n) AS percentual "
                f"FROM diagnostico GROUP BY _ano" for n in flags) + " ORDER BY ano,regra")
            # Exemplos por regra/ano, em vez de milhões de linhas problemáticas em RAM.
            campos_exemplo = ",".join(identificador(c) for c in colunas)
            exportar("amostras_alertas", " UNION ALL ".join(
                f"(SELECT _ano AS ano,{literal(n)} AS regra,_n AS ocorrencias,{campos_exemplo} "
                f"FROM diagnostico WHERE {identificador(n)} QUALIFY row_number() OVER "
                f"(PARTITION BY _ano ORDER BY {d} NULLS FIRST,{uf}) <= 20)" for n in flags))
            exportar("ranking_qualidade_uf", f"""SELECT _ano AS ano,
                CASE WHEN uf_ausente OR uf_invalida THEN '[UF inválida/ausente]' ELSE _uf END AS uf,
                sum(_n) AS registros, sum(_n-1) AS duplicados_excedentes,
                100.0*sum(_n-1)/sum(_n) AS percentual_duplicados,
                100.0*sum(CASE WHEN {uniao} THEN _n ELSE 0 END)/sum(_n) AS percentual_com_alerta,
                dense_rank() OVER(PARTITION BY _ano ORDER BY
                  100.0*sum(CASE WHEN {uniao} THEN _n ELSE 0 END)/sum(_n)) AS posicao_menos_alertas
                FROM diagnostico GROUP BY _ano,uf ORDER BY ano,posicao_menos_alertas,uf""")
            con.execute(f"""CREATE TABLE precos_uf AS SELECT _ano AS ano,_produto AS produto,
                _unidade AS unidade,_uf AS uf,count(*) AS observacoes_distintas,
                sum(_n) AS registros_origem,avg(_preco) AS preco_medio,
                median(_preco) AS preco_mediano,min(_preco) AS preco_minimo,max(_preco) AS preco_maximo,
                count(DISTINCT _data) AS dias_observados
                FROM diagnostico WHERE NOT (data_ausente OR data_invalida OR data_futura
                    OR data_fora_ano_origem OR preco_venda_ausente OR preco_venda_nao_numerico
                    OR preco_venda_nao_positivo OR uf_ausente OR uf_invalida
                    OR produto_ausente OR unidade_ausente)
                GROUP BY ALL""")
            exportar("cobertura_precos_uf", "SELECT *, observacoes_distintas >= "
                     + str(int(min_observacoes)) + " AS elegivel_ranking FROM precos_uf ORDER BY ano,produto,unidade,uf")
            exportar("ranking_precos_uf", f"""SELECT *,
                dense_rank() OVER(PARTITION BY ano,produto,unidade ORDER BY preco_medio) AS posicao_mais_barato,
                dense_rank() OVER(PARTITION BY ano,produto,unidade ORDER BY preco_medio DESC) AS posicao_mais_caro
                FROM precos_uf WHERE observacoes_distintas >= {int(min_observacoes)}
                ORDER BY ano,produto,unidade,posicao_mais_barato,uf""")
            total = int(duplicados["registros"].sum())
            if total == 0:
                raise ValueError("Os Parquets selecionados não possuem registros.")
            parametros.update({"registros": total, "arquivos_parquet": len(arquivos),
                               "colunas_originais": colunas, "tabelas": tabelas})
    (saida / "resumo.json").write_text(json.dumps(parametros, ensure_ascii=False, indent=2), encoding="utf-8")
    LOG.info("Análise concluída: %s", saida)
    return {"pasta": str(saida), **parametros}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raiz", default=".")
    parser.add_argument("--manifesto")
    parser.add_argument("--memoria", default="2GB")
    parser.add_argument("--min-observacoes", type=int, default=30)
    parser.add_argument("--data-referencia")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    print(json.dumps(executar_analise(**vars(args)), ensure_ascii=False, indent=2))
