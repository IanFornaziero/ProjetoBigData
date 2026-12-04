import json
import csv
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from src.ingestao_parte2 import contar_csv,coletar,ingerir_hdfs,validar_destino,META_LINHAS
from test_coleta import Sessao,pagina


class IngestaoParte2Test(unittest.TestCase):
    def test_recupera_aspas_irregulares_sem_perder_registros(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'original.csv'
            dados=b'A;B\n1;"posto "CENTRO"\n2;"duas\nlinhas"\n3;ok\n4;"x"texto\n'
            p.write_bytes(dados)
            r=contar_csv(p)
            self.assertEqual(r['linhas'],4)
            self.assertEqual(r['registros_aspas_irregulares'],2)
            self.assertEqual(r['linhas_estrutura_irregular'],0)
            self.assertEqual(r['amostras_aspas_irregulares'][0]['linha_inicio'],2)
            self.assertEqual(r['amostras_aspas_irregulares'][1]['linha_inicio'],6)
            self.assertEqual(p.read_bytes(),dados)

    def test_nao_declara_contagem_valida_com_aspas_abertas_ate_eof(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'original.csv'
            p.write_text('A;B\n1;"aberta\n2;outra\n',encoding='utf-8')
            with self.assertRaises(csv.Error):
                contar_csv(p)

    def test_contagem_preserva_erros_e_arquivo(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'original.csv'
            dados='A;B\n1;2\n1;2\n3\n4;5;6\n\n7;"duas\nlinhas"\n'.encode()
            p.write_bytes(dados)
            r=contar_csv(p)
            self.assertEqual(r['linhas'],5)
            self.assertEqual(r['registros_csv'],6)
            self.assertEqual(r['linhas_vazias'],1)
            self.assertEqual(r['linhas_estrutura_irregular'],3)
            self.assertEqual(p.read_bytes(),dados)

    def test_coleta_conta_uma_vez_e_nao_altera_ponteiro_parte1(self):
        with tempfile.TemporaryDirectory() as tmp:
            raiz=Path(tmp); meta=raiz/'data/bronze/anp/metadados'; meta.mkdir(parents=True)
            ponteiro=meta/'ultima_execucao.json'; ponteiro.write_text('{"parte":1}')
            with patch('src.ingestao_parte2.criar_sessao',return_value=Sessao()):
                r=coletar(raiz,2021,2021)
                r2=coletar(raiz,2021,2021)
            self.assertEqual(r['linhas'],2)
            self.assertEqual(r2['linhas'],2)
            self.assertEqual(r['linhas_faltantes'],META_LINHAS-2)
            self.assertFalse(r['meta_atingida'])
            self.assertEqual(ponteiro.read_text(),'{"parte":1}')

    def test_hdfs_preserva_originais_e_audita_sem_contar_replicas(self):
        with tempfile.TemporaryDirectory() as tmp:
            raiz=Path(tmp)
            with patch('src.ingestao_parte2.criar_sessao',return_value=Sessao()):
                coleta=coletar(raiz,2021,2021)
            def fake(args,timeout=300):
                if '-stat' in args:
                    return str(len(Sessao().dados_csv))
                if 'fsck' in args:
                    return 'HEALTHY\nTotal blocks (validated): 2\nUnder-replicated blocks: 0\n'
                return ''
            with patch('src.ingestao_parte2.comando',side_effect=fake) as cli:
                r=ingerir_hdfs(coleta['manifesto'],raiz,'/datalake/bronze/anp/teste')
            self.assertEqual(r['linhas'],2)
            self.assertFalse(r['meta_atingida'])
            put=[c.args[0] for c in cli.call_args_list if '-put' in c.args[0]]
            self.assertEqual(len(put),3) # dois originais e manifesto de metadados
            self.assertTrue(all('-f' not in c for c in put))
            self.assertTrue((Path(r['relatorios'])/'fsck.txt').is_file())

    def test_recusa_destino_e_manifesto_incompleto(self):
        with self.assertRaises(ValueError):
            validar_destino('/datalake/bronze/anp/../../silver')
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'manifesto.json'; p.write_text('[{"status":"erro"}]')
            with self.assertRaises(ValueError):
                ingerir_hdfs(p,tmp)


if __name__=='__main__':
    unittest.main()
