import hashlib
import tempfile
import unittest
import zipfile
from pathlib import Path
from spark.silver import extrair_zip_verificado,sha256,encoding_spark


class SilverZipTest(unittest.TestCase):
    def test_alias_python_tem_equivalente_java_sem_mudar_bytes(self):
        for alias in ('latin-1','latin1','latin_1','ISO-8859-1'):
            self.assertEqual(encoding_spark(alias),'ISO-8859-1')
        self.assertEqual(encoding_spark('utf-8-sig'),'UTF-8')
        self.assertEqual(encoding_spark('utf8'),'UTF-8')
        self.assertEqual(encoding_spark('windows-1252'),'windows-1252')
        with self.assertRaises(LookupError): encoding_spark('encoding-inexistente')
    def test_extrai_membros_verifica_hash_e_preserva_original(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'original.zip'
            dados=b'A;B\n1;2\n'
            with zipfile.ZipFile(p,'w') as z:
                z.writestr('../fora.csv',dados)
                z.writestr('segundo.csv',dados)
                z.writestr('nota.txt','ignorar')
            antes=p.read_bytes()
            meta=[{'membro':s,'csv_sha256':hashlib.sha256(dados).hexdigest()} for s in ('../fora.csv','segundo.csv')]
            result=extrair_zip_verificado(p,meta,tmp,sha256(p))
            self.assertEqual(len(result),2)
            self.assertTrue(all(local.parent==Path(tmp) for _,local in result))
            self.assertTrue(all(local.read_bytes()==dados for _,local in result))
            self.assertEqual(p.read_bytes(),antes)
            with self.assertRaisesRegex(ValueError,'Hash do ZIP'):
                extrair_zip_verificado(p,meta,tmp,'incorreto')
            meta[0]['csv_sha256']='incorreto'
            with self.assertRaisesRegex(ValueError,'Hash do CSV'):
                extrair_zip_verificado(p,meta,tmp,sha256(p))

    def test_membro_ausente_nao_e_silenciosamente_ignorado(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'original.zip'
            with zipfile.ZipFile(p,'w') as z:
                z.writestr('x.csv','A\n1\n')
            with self.assertRaisesRegex(ValueError,'Membros CSV'):
                extrair_zip_verificado(p,[],tmp,sha256(p))
