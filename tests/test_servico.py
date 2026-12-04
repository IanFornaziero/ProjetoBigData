import unittest
from decimal import Decimal
from servico.comum import validar,bson_valor,normal
from servico.publicar import postgres_sql
from mongodb.pipelines import pipeline


class ServicoTest(unittest.TestCase):
    def test_portabilidade_sql_e_pipelines(self):
        sqls=postgres_sql(dict(inicio=2018,fim=2025))
        self.assertEqual(len(sqls),10)
        self.assertTrue(all('QUANTILE(' not in sql and 'ADD_MONTHS(' not in sql for _,sql in sqls))
        for i in (3,4,5,6,7,10): self.assertTrue(pipeline(i)[1])

    def test_comparacao_numerica_datas_ordem_e_divergencia(self):
        a=[{'ano':2025,'produto':'ETANOL','preco':Decimal('4.123400')},{'ano':2024,'produto':'GASOLINA','preco':Decimal('5.0')}]
        b=[{'ano':2024,'produto':'GASOLINA','preco':5.0},{'ano':2025,'produto':'ETANOL','preco':4.1234}]
        validar(a,b)
        self.assertEqual(normal(bson_valor(Decimal('4.00'))),Decimal('4.00'))
        b[0]['preco']=7
        with self.assertRaises(ValueError): validar(a,b)
