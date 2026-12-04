import json
import tempfile
import unittest
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.analise import executar_analise


class AnaliseTest(unittest.TestCase):
    def test_metricas_e_ranking_sem_alterar_bronze(self):
        with tempfile.TemporaryDirectory() as tmp:
            raiz = Path(tmp)
            # Duplicado atravessa arquivos diferentes, com controles distintos.
            colunas = ["Estado - Sigla", "Produto", "Data da Coleta", "Valor de Venda",
                       "Unidade de Medida", "Valor de Compra", "Revenda"]
            registros = [
                ["SP", "GASOLINA", "01/01/2021", "5,00", "R$ / litro", "", "A"],
                ["RJ", "GASOLINA", "02/01/2021", "7,00", "R$ / litro", "", "B"],
                ["SP", "DIESEL", "31/02/2021", "-1,00", "R$ / litro", "", "C"],
                ["XX", "GASOLINA", "01/01/2022", "abc", "R$ / litro", "", "D"],
                [None, "GASOLINA", "01/01/2030", "0", "R$ / litro", "", "E"],
                ["   ", "GASOLINA", "NA", "", "R$ / litro", "", "F"],
                ["NULL", "GASOLINA", "2021-01-01", "inf", "R$ / litro", "-2", "G"],
            ]
            repetido = [registros[0], ["SP", "GASOLINA", "03/01/2021", "9.00", "R$ / litro", "", "H"]]
            recursos, conteudos = [], {}
            for semestre, dados in ((1, registros), (2, repetido)):
                arquivo = raiz / f"parte{semestre}.parquet"
                tabela = pa.table({c: pa.array([r[i] for r in dados], type=pa.string())
                                   for i, c in enumerate(colunas)})
                tabela = tabela.append_column("_bronze_registro", pa.array(list(range(len(dados)))))
                pq.write_table(tabela, arquivo)
                conteudos[arquivo] = arquivo.read_bytes()
                recursos.append({"grupo": "ca", "ano": 2021, "semestre": semestre,
                                 "status": "concluido", "csvs": [{"parquet_local": str(arquivo)}]})
            manifesto = raiz / "manifesto.json"
            manifesto.write_text(json.dumps(recursos), encoding="utf-8")
            saida = executar_analise(raiz, manifesto, min_observacoes=1, data_referencia="2026-11-15")

            def ler(nome):
                return pd.read_csv(saida["tabelas"][nome], keep_default_na=False)

            dup = ler("duplicados_por_ano").iloc[0]
            self.assertEqual(dup["registros"], 9)
            self.assertEqual(dup["duplicados_excedentes"], 1)
            self.assertEqual(dup["registros_em_grupos_duplicados"], 2)
            self.assertAlmostEqual(dup["percentual_duplicados"], 100/9)
            nulos = ler("nulos_por_ano").query("coluna == 'Estado - Sigla'").iloc[0]
            self.assertEqual(nulos["nulos_fisicos"], 1)
            self.assertEqual(nulos["vazios_ou_espacos"], 1)
            self.assertEqual(nulos["marcadores"], 1)
            self.assertEqual(nulos["ausentes_total"], 3)
            regras = ler("invalidos_por_ano").set_index("regra")
            self.assertEqual(regras.loc["data_invalida", "ocorrencias"], 2)
            self.assertEqual(regras.loc["data_futura", "ocorrencias"], 1)
            self.assertEqual(regras.loc["preco_venda_nao_positivo", "ocorrencias"], 2)
            self.assertEqual(regras.loc["uf_invalida", "ocorrencias"], 1)
            ranking = ler("ranking_precos_uf").set_index("uf")
            self.assertEqual(ranking.loc["SP", "preco_medio"], 7)
            self.assertEqual(ranking.loc["SP", "observacoes_distintas"], 2)
            self.assertEqual(ranking.loc["SP", "registros_origem"], 3)
            self.assertEqual(ranking.loc["SP", "posicao_mais_barato"], ranking.loc["RJ", "posicao_mais_barato"])
            for arquivo, antes in conteudos.items():
                self.assertEqual(arquivo.read_bytes(), antes)
            # Mínimo de observações não deve gerar ranking para UF sem cobertura.
            outra = executar_analise(raiz, manifesto, min_observacoes=30, data_referencia="2026-11-15")
            self.assertTrue(pd.read_csv(outra["tabelas"]["ranking_precos_uf"]).empty)

    def test_recusa_coleta_incompleta(self):
        with tempfile.TemporaryDirectory() as tmp:
            manifesto = Path(tmp) / "manifesto.json"
            manifesto.write_text(json.dumps([{"grupo": "ca", "status": "erro"}]))
            with self.assertRaisesRegex(ValueError, "concluídos"):
                executar_analise(tmp, manifesto)

    def test_ano_da_origem_e_denominadores_separados(self):
        with tempfile.TemporaryDirectory() as tmp:
            raiz = Path(tmp)
            recursos = []
            for ano, precos in ((2021, ["5,00", "5,00"]), (2022, [""])):
                arquivo = raiz / f"{ano}.parquet"
                pq.write_table(pa.table({
                    "Estado - Sigla": ["SP"] * len(precos),
                    "Produto": ["GASOLINA"] * len(precos),
                    "Data da Coleta": ["31/02/2021"] * len(precos),
                    "Valor de Venda": precos,
                    "Unidade de Medida": ["R$ / litro"] * len(precos),
                }), arquivo)
                recursos.append({"grupo": "ca", "ano": ano, "semestre": 1,
                                 "status": "concluido", "csvs": [{"parquet_local": str(arquivo)}]})
            manifesto = raiz / "manifesto.json"
            manifesto.write_text(json.dumps(recursos))
            resultado = executar_analise(raiz, manifesto, data_referencia="2026-11-15")
            duplicados = pd.read_csv(resultado["tabelas"]["duplicados_por_ano"]).set_index("ano")
            self.assertEqual(duplicados.loc[2021, "percentual_duplicados"], 50)
            self.assertEqual(duplicados.loc[2022, "percentual_duplicados"], 0)
            nulos = pd.read_csv(resultado["tabelas"]["nulos_por_ano"])
            preco = nulos[nulos["coluna"] == "Valor de Venda"].set_index("ano")
            self.assertEqual(preco.loc[2021, "percentual_ausentes"], 0)
            self.assertEqual(preco.loc[2022, "percentual_ausentes"], 100)


if __name__ == "__main__":
    unittest.main()
