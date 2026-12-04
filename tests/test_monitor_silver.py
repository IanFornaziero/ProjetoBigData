import unittest
from unittest.mock import patch
from benchmarks.executar_silver import memoria_bytes,resumir,amostrar,classificar_saida


class MonitorSilverTest(unittest.TestCase):
    def test_timeout_externo_nao_e_sucesso_nem_excecao_de_dados(self):
        self.assertEqual(classificar_saida(124)['status'],'timeout')
        self.assertIn('limite',classificar_saida(124)['erro'])
        self.assertEqual(classificar_saida(0)['status'],'concluido')
        self.assertEqual(classificar_saida(1)['status'],'falha')
        self.assertEqual(classificar_saida(137)['status'],'falha')  # Não afirmar timeout/OOM sem evidência.
    def test_unidades_e_media_ponderada(self):
        self.assertEqual(memoria_bytes('1.5GiB'),1.5*1024**3)
        m=resumir([{'tempo_s':0,'cpu_pct':20,'ram_bytes':100},
                   {'tempo_s':2,'cpu_pct':80,'ram_bytes':400}])
        self.assertEqual(m['cpu_media_pct'],50)
        self.assertEqual(m['ram_max_bytes'],400)
        self.assertIsNone(resumir([])['cpu_max_pct'])

    def test_nao_confunde_amostra_parcial_com_cluster_completo(self):
        with patch('benchmarks.executar_silver.subprocess.run') as run:
            run.return_value.returncode=0
            run.return_value.stdout=''
            with self.assertRaisesRegex(RuntimeError,'incompleta'):
                amostrar(['a','b'])
