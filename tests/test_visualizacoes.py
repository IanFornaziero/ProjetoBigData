import gzip
import json
import tempfile
import unittest
import importlib.util
from datetime import date
from pathlib import Path
from unittest.mock import patch, MagicMock

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pandas as pd
import numpy as np
import plotly.graph_objects as go
import plotly.io as pio

from src.visualizacoes import executar_visualizacoes, executar_em_processo, preparar_figura_json


class VisualizacoesTest(unittest.TestCase):
    def test_exportacao_com_nulos_nullable_em_customdata_e_datas(self):
        # Reproduz calendário mensal sem observações: customdata mistura Int64 e float.
        df=pd.DataFrame({'mes':pd.date_range('2025-01-01',periods=3,freq='MS'),
            'preco':[5.,float('nan'),6.], 'observacoes':pd.array([10,None,12],dtype='Int64'),
            'variacao':[float('nan'),float('nan'),20.]})
        fig=go.Figure(go.Scatter(x=df['mes'],y=[5.,None,6.],
            customdata=np.array([[10,float('nan')],[pd.NA,float('nan')],[12,20]],dtype=object)))
        limpa=preparar_figura_json(fig)
        motores=['json']+(['orjson'] if importlib.util.find_spec('orjson') else [])
        with tempfile.TemporaryDirectory() as tmp:
            for motor in motores:
                with self.subTest(motor=motor):
                    texto=pio.to_json(limpa,engine=motor)
                    dados=json.loads(texto)['data'][0]
                    self.assertEqual(dados['customdata'][1],[None,None])
                    self.assertIsNone(dados['y'][1])
                    self.assertTrue(str(dados['x'][0]).startswith('2025-01-01'))
            limpa.write_html(Path(tmp)/'mensal.html')
            limpa.write_json(Path(tmp)/'mensal.json')
        self.assertIs(df.loc[1,'observacoes'],pd.NA)

    def test_formulas_persistencia_e_execucao_sem_rede(self):
        with tempfile.TemporaryDirectory() as tmp:
            raiz=Path(tmp); snapshot=raiz/'silver'; snapshot.mkdir()
            linhas=[]
            for ano,uf,gas,etanol in [(2018,'SP',4,2),(2018,'RJ',6,4),(2025,'SP',8,4),(2025,'RJ',6,4)]:
                for produto,preco in [('GASOLINA',gas),('ETANOL',etanol)]:
                    for _ in range(3 if uf=='SP' else 1):
                        linhas.append(dict(ano=ano,ano_origem=ano,uf_particao=uf,estado_sigla=uf,
                            produto=produto,unidade_de_medida='R$ / litro',data_coleta=date(ano,1,1),
                            valor_de_venda=float(preco),valor_de_compra=2.,bandeira='BANDEIRA A',
                            cnpj_revenda='00123456000199',registro_invalido=False,duplicado_excedente=False,
                            preco_compra_invalido=False))
            pq.write_table(pa.Table.from_pylist(linhas),snapshot/'dados.parquet')
            antes=(snapshot/'dados.parquet').read_bytes()
            geo=raiz/'ufs.geojson'
            recurso=Path(__file__).resolve().parents[1]/'resources/mapas/ufs.geojson.gz'
            geo.write_bytes(gzip.decompress(recurso.read_bytes()))
            with patch('requests.sessions.Session.request',side_effect=AssertionError('Rede proibida')):
                r=executar_visualizacoes(raiz,snapshot=snapshot,geojson=geo,ano_inicio=2018,ano_fim=2025,min_observacoes=1)
            # Painel fixo exige todos os anos: lacunas não inventam uma série nacional.
            with duckdb.connect() as con:
                n=con.execute('SELECT count(*) FROM read_parquet(?)',[r['tabelas']['media_nacional']]).fetchone()[0]
                self.assertEqual(n,0)
                uf=con.execute("SELECT aumento_desde_base_pct,variacao_anual_pct FROM read_parquet(?) WHERE produto='GASOLINA' AND estado_sigla='SP' AND ano=2025",[r['tabelas']['precos_uf_ano']]).fetchone()
                self.assertEqual(uf[0],100)
                self.assertIsNone(uf[1])
                markup=con.execute("SELECT acrescimo_sobre_compra_pct FROM read_parquet(?) WHERE produto='GASOLINA'",[r['tabelas']['acrescimo_por_bandeira']]).fetchone()[0]
                self.assertEqual(markup,100)
                observacoes=str(Path(r['gold'])/'observacoes_enriquecidas/**/*.parquet')
                indevidos=con.execute('SELECT count(*) FROM read_parquet(?) WHERE ano=2025 AND acrescimo_compra_venda_pct IS NOT NULL',[observacoes]).fetchone()[0]
                self.assertEqual(indevidos,0)
            self.assertEqual((snapshot/'dados.parquet').read_bytes(),antes)
            self.assertTrue((Path(r['pasta'])/'01_aumento_nacional.html').exists())
            self.assertTrue((Path(r['pasta'])/'plotly.min.js').exists())
            self.assertTrue(all(Path(p).is_file() for p in r['tabelas'].values()))
            self.assertTrue(all(Path(p).is_file() for p in r['graficos'].values()))
            self.assertFalse(any(Path(tmp).glob('anp_visualizacoes_*')))

    def test_media_entre_estados_e_percentual_gasolina(self):
        # Período curto completo para verificar pesos iguais por UF, apesar de n diferentes.
        with tempfile.TemporaryDirectory() as tmp:
            raiz=Path(tmp); snap=raiz/'silver'; snap.mkdir()
            linhas=[]
            for ano,uf,g,e in [(2018,'SP',4,2),(2018,'RJ',6,4),(2019,'SP',8,4),(2019,'RJ',6,4)]:
                for produto,p in [('GASOLINA',g),('ETANOL',e)]:
                    linhas += [dict(ano=ano,ano_origem=ano,uf_particao=uf,estado_sigla=uf,produto=produto,
                        unidade_de_medida='R$ / litro',data_coleta=date(ano,1,1),valor_de_venda=float(p),
                        valor_de_compra=None,bandeira='A',cnpj_revenda='001',registro_invalido=False,
                        duplicado_excedente=False,preco_compra_invalido=False)]*(3 if uf=='SP' else 1)
            t=pa.Table.from_pylist(linhas)
            pq.write_table(t,snap/'dados.parquet')
            geo=raiz/'ufs.json'; geo.write_bytes(gzip.decompress((Path(__file__).resolve().parents[1]/'resources/mapas/ufs.geojson.gz').read_bytes()))
            r=executar_visualizacoes(raiz,snapshot=snap,geojson=geo,ano_inicio=2018,ano_fim=2019,ano_destaque=2019,min_observacoes=1)
            with duckdb.connect() as con:
                m=con.execute("SELECT preco_medio_nacional,aumento_desde_base_pct FROM read_parquet(?) WHERE produto='GASOLINA' AND ano=2019",[r['tabelas']['media_nacional']]).fetchone()
                self.assertEqual(m[0],7)
                self.assertAlmostEqual(m[1],40)
                d=con.execute('SELECT etanol_mais_barato_pct FROM read_parquet(?) WHERE ano=2018',[r['tabelas']['etanol_gasolina']]).fetchone()[0]
                self.assertEqual(d,40)

    def test_interrupcao_encerra_processo_pesado(self):
        with tempfile.TemporaryDirectory() as tmp:
            processo=MagicMock()
            processo.stdout.__iter__.side_effect=KeyboardInterrupt()
            processo.poll.return_value=None
            with patch('src.visualizacoes.subprocess.Popen',return_value=processo):
                with self.assertRaises(KeyboardInterrupt):
                    executar_em_processo({},'script.py',Path(tmp)/'resultado.json')
            processo.terminate.assert_called_once()
            processo.wait.assert_called_once_with(timeout=5)

    def test_interrupcao_forca_encerramento_se_necessario(self):
        import subprocess
        with tempfile.TemporaryDirectory() as tmp:
            processo=MagicMock()
            processo.stdout.__iter__.side_effect=KeyboardInterrupt()
            processo.poll.return_value=None
            processo.wait.side_effect=[subprocess.TimeoutExpired('processo',5),0]
            with patch('src.visualizacoes.subprocess.Popen',return_value=processo):
                with self.assertRaises(KeyboardInterrupt):
                    executar_em_processo({},'script.py',Path(tmp)/'resultado.json')
            processo.kill.assert_called_once()

    def test_cancelamento_encerra_filho_real(self):
        import subprocess
        import sys
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as tmp:
            script=Path(tmp)/'ocupado.py'
            script.write_text("import time\nprint('iniciou',flush=True)\ntime.sleep(60)\n",encoding='utf-8')
            filho=subprocess.Popen([sys.executable,'-u',str(script)],stdout=subprocess.PIPE,text=True)
            class Saida:
                def __iter__(self):
                    filho.stdout.readline()
                    raise KeyboardInterrupt()
                def close(self):
                    filho.stdout.close()
            proxy=SimpleNamespace(stdout=Saida(),poll=filho.poll,terminate=filho.terminate,wait=filho.wait,kill=filho.kill)
            try:
                with patch('src.visualizacoes.subprocess.Popen',return_value=proxy):
                    with self.assertRaises(KeyboardInterrupt):
                        executar_em_processo({},script,Path(tmp)/'resultado.json')
                self.assertIsNotNone(filho.poll())
            finally:
                if filho.poll() is None:
                    filho.kill(); filho.wait(timeout=5)


if __name__=='__main__':
    unittest.main()
