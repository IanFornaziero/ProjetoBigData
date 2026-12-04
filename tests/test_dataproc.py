import unittest
from cloud.dataproc import configuracao,criar_cluster


class DataprocTest(unittest.TestCase):
    def test_configuracao_sem_criar_recursos(self):
        c=configuracao('projeto-anp-teste','projeto-anp-teste-dados')
        cfg=c['config']
        self.assertEqual(cfg['worker_config']['num_instances'],2)
        self.assertTrue(cfg['gce_cluster_config']['internal_ip_only'])
        self.assertEqual(cfg['lifecycle_config']['auto_delete_ttl']['seconds'],7200)
        self.assertEqual(cfg['software_config']['properties']['hdfs:dfs.replication'],'2')

    def test_criacao_exige_acao_explicita_antes_de_acessar_api(self):
        with self.assertRaises(PermissionError):
            criar_cluster(configuracao('projeto-anp-teste','projeto-anp-teste-dados'),'us-central1')

    def test_recusa_placeholders(self):
        with self.assertRaises(ValueError):
            configuracao('seu-projeto','seu-bucket')


if __name__=='__main__':
    unittest.main()
