import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.tratamento import executar_tratamento


class TratamentoTest(unittest.TestCase):
    def test_tipos_flags_sem_rede_e_bronze_intacta(self):
        with tempfile.TemporaryDirectory() as tmp:
            raiz = Path(tmp)
            comum = {"Estado - Sigla":"sp", "Regiao - Sigla":"se", "Municipio":"SAO PAULO",
                     "Produto":"gasolina", "Data da Coleta":"01/01/2021", "Valor de Venda":"5,99",
                     "Valor de Compra":"", "Unidade de Medida":"R$ / litro", "CNPJ da Revenda":"00123456000199",
                     "Cep":"01234-000", "Numero Rua":"S/N"}
            linhas = [comum.copy(),comum.copy(),{**comum,"Data da Coleta":"31/02/2021","Valor de Venda":"-1"},
                      {**comum,"Data da Coleta":"01/01/2030","Valor de Venda":"inf","Municipio":"SEM MUNICIPIO"},
                      {**comum,"Valor de Venda":"5,12345","Municipio":"Ambíguo"}]
            bronze = raiz / "fonte.parquet"
            tabela = pa.Table.from_pylist(linhas).append_column("_bronze_registro",pa.array([1,2,3,4,5]))
            pq.write_table(tabela,bronze)
            antes = bronze.read_bytes()
            manifesto = raiz / "manifesto.json"
            manifesto.write_text(json.dumps([{"grupo":"ca","ano":2021,"semestre":1,"status":"concluido",
                                             "csvs":[{"parquet_local":str(bronze)}]}]))
            with patch('requests.sessions.Session.request', side_effect=AssertionError('Rede proibida no tratamento')):
                resultado = executar_tratamento(raiz,manifesto,data_referencia="2026-11-15")
            self.assertEqual(resultado["linhas_antes"],5)
            self.assertEqual(resultado["linhas_depois"],5)
            self.assertEqual(bronze.read_bytes(),antes)
            with duckdb.connect() as con:
                dados = con.execute("SELECT * FROM read_parquet(?,hive_partitioning=true) ORDER BY registro_origem",
                                    [str(Path(resultado['saida'])/'**/*.parquet')]).fetchdf()
                tipos = dict(r[:2] for r in con.execute("DESCRIBE SELECT * FROM read_parquet(?)",[str(Path(resultado['saida'])/'**/*.parquet')]).fetchall())
            self.assertEqual(tipos['cnpj_revenda'],'VARCHAR')
            self.assertEqual(tipos['cep'],'VARCHAR')
            self.assertEqual(tipos['data_coleta'],'DATE')
            self.assertEqual(tipos['valor_de_venda'],'DECIMAL(18,4)')
            self.assertEqual(dados.iloc[0]['cep'],'01234-000')
            self.assertEqual(dados.iloc[0]['cnpj_revenda'],'00123456000199')
            self.assertEqual(int(dados['duplicado_excedente'].sum()),1)
            self.assertTrue(dados.iloc[2]['data_invalida'])
            self.assertTrue(dados.iloc[3]['data_futura'])
            self.assertTrue(pd.isna(dados.iloc[4]['valor_de_venda']))
            self.assertTrue(pd.isna(dados.iloc[2]['data_coleta']))
            self.assertFalse(any('ibge' in c for c in dados.columns))
            self.assertFalse((Path(resultado['relatorios'])/'municipios_nao_combinados.csv').exists())
            self.assertTrue((Path(resultado['relatorios'])/'log_limpeza.csv').is_file())

    def test_outlier_marcado_sem_substituir_preco(self):
        with tempfile.TemporaryDirectory() as tmp:
            raiz = Path(tmp)
            dados = [{"Estado - Sigla":"SP","Municipio":"SÃO PAULO","Produto":"GASOLINA",
                      "Data da Coleta":"01/01/2021","Valor de Venda":str(p),"Unidade de Medida":"R$ / litro"}
                     for p in list(range(1,32))+[1000]]
            bronze = raiz/'bronze.parquet'
            pq.write_table(pa.Table.from_pylist(dados),bronze)
            manifesto = raiz/'manifesto.json'
            manifesto.write_text(json.dumps([{"grupo":"ca","ano":2021,"semestre":1,"status":"concluido",
                                             "csvs":[{"parquet_local":str(bronze)}]}]))
            r = executar_tratamento(raiz,manifesto,data_referencia='2026-11-15')
            with duckdb.connect() as con:
                valores = con.execute("SELECT valor_de_venda FROM read_parquet(?) WHERE outlier_preco_iqr",
                                      [str(Path(r['saida'])/'**/*.parquet')]).fetchall()
            self.assertEqual(len(valores),1)
            self.assertEqual(float(valores[0][0]),1000)
            self.assertEqual(r['linhas_depois'],32)


if __name__ == '__main__':
    unittest.main()
