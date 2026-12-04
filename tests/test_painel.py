import unittest
import pandas as pd
from app.analises import nacional,etanol,variacoes
from app.iniciar import token_ngrok
from app.mapas import orientar_d3


class PainelTest(unittest.TestCase):
    def test_geometria_d3_exterior_horario_sem_mutar_fonte(self):
        g={'features':[{'geometry':{'type':'Polygon','coordinates':[[[0,0],[1,0],[1,1],[0,1],[0,0]]]}}]}
        r=orientar_d3(g)['features'][0]['geometry']['coordinates'][0]
        self.assertLess(sum(a[0]*b[1]-b[0]*a[1] for a,b in zip(r,r[1:])),0)
        self.assertEqual(g['features'][0]['geometry']['coordinates'][0][1],[1,0])
    def test_token_aceita_valor_ou_comando_copiado(self):
        self.assertEqual(token_ngrok('ngrok config add-authtoken exemplo'),'exemplo')
        self.assertEqual(token_ngrok(' exemplo '),'exemplo')
    def test_painel_fixo_nao_troca_ufs_entre_anos(self):
        d=pd.DataFrame([dict(ano=a,produto='GASOLINA',unidade_de_medida='L',estado_sigla=uf,preco_medio=p) for a,uf,p in [(2018,'SP',4),(2019,'SP',5),(2019,'RJ',100)]])
        r=nacional(d,2018,2019)
        self.assertEqual(list(r.ufs),[1,1]); self.assertAlmostEqual(r.iloc[1].aumento_pct,25)
        self.assertAlmostEqual(r.iloc[1].variacao_pct,25)

    def test_variacao_mensal_nao_atravessa_lacunas(self):
        d=pd.DataFrame({'produto':['GASOLINA']*3,'competencia':pd.to_datetime(['2025-01-01','2025-03-01','2025-04-01']),'preco_medio':[4,8,10]})
        r=variacoes(d,['produto'],'competencia')
        self.assertTrue(pd.isna(r.iloc[1].variacao_pct)); self.assertEqual(r.iloc[2].variacao_pct,25)
