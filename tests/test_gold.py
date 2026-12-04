import unittest
from pathlib import Path
from spark.gold import consultas,DESCRICOES


class GoldTest(unittest.TestCase):
    def test_dez_consultas_e_parametros(self):
        texto=(Path(__file__).resolve().parents[1]/'warehouse/consultas.sql').read_text(encoding='utf-8')
        sqls=consultas(texto,dict(db='teste',inicio=2018,fim=2025,anos=8,destaque=2025,uf='SP',minimo=30))
        self.assertEqual([n for n,_ in sqls],list(range(1,11)))
        self.assertTrue(all('$' not in sql for _,sql in sqls))
        self.assertIn('2020-08-31',sqls[5][1])
        self.assertIn('dim_revenda',DESCRICOES)
        self.assertIn('dim_tempo',DESCRICOES)
