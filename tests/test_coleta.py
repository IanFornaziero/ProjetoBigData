"""Verificações offline de preservação, integridade e retomada."""
import csv
import json
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

import pyarrow.parquet as pq
from requests.exceptions import ChunkedEncodingError

from src.coleta import (
    PAGINA, Recurso, baixar, benchmark, converter_csv, descobrir_recursos,
    executar, preparar_csvs, sha256,
)


def pagina(anos=(2021,), grupos=("ca", "glp")):
    html = '<div id="parent-fieldname-text"><h2>Dados semanais agrupados por semestre</h2>'
    for grupo in grupos:
        titulo = "Combustíveis automotivos" if grupo == "ca" else "GLP P13"
        html += f"<h3>{titulo}</h3>"
        for ano in anos:
            for semestre in (1, 2):
                # O nome propositalmente não codifica o período.
                html += (f'<a href="https://www.gov.br/{grupo}/nome-irregular-{ano}-{semestre}.csv">'
                         f'{semestre}º semestre de {ano}</a>')
    html += '<h2>Dados semanais agrupados mensalmente</h2><h3>GLP P13</h3>'
    html += '<a href="https://www.gov.br/mensal.csv">1º semestre de 2021</a></div>'
    return html.encode()


class Resposta:
    def __init__(self, url, dados):
        self.url, self.content = url, dados
        self.headers = {"Content-Length": str(len(dados))}

    def raise_for_status(self):
        pass

    def iter_content(self, _):
        yield self.content

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass


class Sessao:
    def __init__(self, dados_csv=b"Produto;Valor de Venda\nGASOLINA;5,00\n", falha=None):
        self.chamadas = []
        self.dados_csv, self.falha = dados_csv, falha

    def get(self, url, **kwargs):
        self.chamadas.append(url)
        if url == self.falha:
            raise ValueError("falha simulada")
        return Resposta(url, pagina(grupos=("ca",)) if url == PAGINA else self.dados_csv)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass


class ColetaTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.raiz = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_descoberta_por_rotulo_sem_misturar_mensais(self):
        recursos = descobrir_recursos(pagina(), 2021, 2021)
        self.assertEqual(len(recursos), 2)
        self.assertTrue(all(r.grupo == "ca" for r in recursos))
        self.assertTrue(all("nome-irregular" in r.url for r in recursos))
        self.assertEqual(recursos[0], Recurso("ca", 2021, 1, recursos[0].url))
        with self.assertRaisesRegex(ValueError, "ausentes"):
            descobrir_recursos(pagina(), 2021, 2022)
        with self.assertRaisesRegex(ValueError, "somente o grupo ca"):
            descobrir_recursos(pagina(), 2021, 2021, ("glp",))

    def test_preserva_valores_e_registros_irregulares(self):
        origem, destino = self.raiz / "origem.csv", self.raiz / "saida.parquet"
        texto = ('CNPJ;Preco;Data;Campo\r\n'
                 '00123;-1,00;31/02/2021;NA\r\n'
                 '00123;-1,00;31/02/2021;NA\r\n'
                 '00000;0,00;NULL;  espaços  \r\n'
                 '1;2;3;\r\n'
                 '1;2\r\n'
                 '1;2;3;4;extra;fim\r\n'
                 '\r\n'
                 '1;2;3;"duas\r\nlinhas"\r\n')
        origem.write_bytes(texto.encode("latin-1"))
        hash_antes = sha256(origem)
        info = converter_csv(origem, destino, {"url": "teste"}, tamanho_lote=2)
        tabela = pq.ParquetFile(destino).read()
        linhas = tabela.to_pylist()
        self.assertEqual(info["encoding"], "latin-1")
        self.assertEqual(info["linhas"], 8)
        self.assertEqual(info["linhas_estrutura_irregular"], 3)
        self.assertEqual(linhas[0]["CNPJ"], "00123")
        self.assertEqual(linhas[0]["Campo"], "NA")
        self.assertEqual(linhas[1]["Preco"], "-1,00")
        self.assertEqual(linhas[2]["Campo"], "  espaços  ")
        self.assertEqual(linhas[3]["Campo"], "")
        self.assertIsNone(linhas[4]["Campo"])
        self.assertEqual(linhas[5]["_bronze_campos_excedentes"], ["extra", "fim"])
        self.assertIsNone(linhas[6]["CNPJ"])
        self.assertEqual(linhas[7]["Campo"], "duas\r\nlinhas")
        self.assertEqual(sha256(origem), hash_antes)
        self.assertEqual(benchmark(origem, destino, info["encoding"], 1)["csv_linhas"], [8])

    def test_utf8_bom_e_aspas_invalidas(self):
        origem, destino = self.raiz / "origem.csv", self.raiz / "saida.parquet"
        origem.write_text('A;B\n001;ação\n', encoding="utf-8-sig")
        converter_csv(origem, destino, {})
        self.assertEqual(pq.ParquetFile(destino).read().column_names[:2], ["A", "B"])
        antes = sha256(destino)
        origem.write_text('A;B\n1;"aspas sem fim\n', encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "ilegível"):
            converter_csv(origem, destino, {})
        self.assertEqual(sha256(destino), antes)
        self.assertFalse(destino.with_suffix(".parquet.part").exists())
        self.assertTrue(origem.exists())

    def test_zip_multiplos_csvs_e_caminho_seguro(self):
        arquivo = self.raiz / "origem.zip"
        with zipfile.ZipFile(arquivo, "w") as pacote:
            pacote.writestr("../../fora.csv", "A;B\n1;2\n")
            pacote.writestr("sub/pesquisa.csv", "A;B\n3;4\n")
            pacote.writestr("README.txt", "ignorar documentação")
        saida = self.raiz / "extraidos"
        csvs = preparar_csvs(arquivo, saida)
        self.assertEqual(len(csvs), 2)
        self.assertTrue(all(p.parent == saida for _, p in csvs))
        self.assertTrue(all(p.read_bytes().startswith(b"A;B") for _, p in csvs))

    def test_download_e_integridade_do_cache(self):
        sessao = Sessao()
        destino = self.raiz / "arquivo.csv"
        url = "https://www.gov.br/a.csv"
        baixar(sessao, url, destino)
        baixar(sessao, url, destino)
        self.assertEqual(len(sessao.chamadas), 1)
        destino.write_bytes(b"corrompido")
        baixar(sessao, url, destino)
        self.assertEqual(len(sessao.chamadas), 2)
        self.assertEqual(destino.read_bytes(), sessao.dados_csv)

    def test_execucao_retomada_e_reconversao(self):
        sessao = Sessao()
        with patch("src.coleta.criar_sessao", return_value=sessao):
            primeiro = executar(self.raiz, 2021, 2021, ("ca",), medir_leitura=True)
            self.assertEqual(primeiro["linhas"], 2)
            self.assertEqual(primeiro["recursos_concluidos"], 2)
            saida = next((self.raiz / "data/bronze/anp/parquet").rglob("*.parquet"))
            instante = saida.stat().st_mtime_ns
            executar(self.raiz, 2021, 2021, ("ca",))
            self.assertEqual(saida.stat().st_mtime_ns, instante)
            saida.write_bytes(b"parquet corrompido")
            executar(self.raiz, 2021, 2021, ("ca",))
            self.assertEqual(pq.ParquetFile(saida).metadata.num_rows, 1)
        self.assertEqual(sum(u != PAGINA for u in sessao.chamadas), 2)
        with (Path(primeiro["pasta_metadados"]) / "metadados.csv").open(encoding="utf-8") as arq:
            self.assertEqual(len(list(csv.DictReader(arq))), 2)

    def test_download_interrompido_reinicia_sem_concatenar_parcial(self):
        url = "https://www.gov.br/interrompido.csv"
        destino = self.raiz / "arquivo.csv"

        class Interrompida(Resposta):
            def iter_content(self, _):
                yield b"pedaco incompleto"
                raise ChunkedEncodingError("Connection broken: IncompleteRead")

        sessao = Sessao()
        with patch.object(sessao, "get", side_effect=[
            Interrompida(url, b""), Resposta(url, sessao.dados_csv),
        ]) as get, patch("src.coleta.time.sleep") as sleep:
            recibo = baixar(sessao, url, destino)
        self.assertEqual(get.call_count, 2)
        sleep.assert_called_once_with(5)
        self.assertEqual(destino.read_bytes(), sessao.dados_csv)
        self.assertEqual(recibo["sha256"], sha256(destino))
        self.assertFalse(destino.with_name(destino.name + ".part").exists())

    def test_download_interrompido_esgota_tentativas_sem_publicar_parcial(self):
        url = "https://www.gov.br/interrompido.csv"
        destino = self.raiz / "arquivo.csv"

        class Interrompida(Resposta):
            def iter_content(self, _):
                yield b"incompleto"
                raise ChunkedEncodingError("IncompleteRead")

        with patch.object(Sessao, "get", return_value=Interrompida(url, b"")) as get:
            with patch("src.coleta.time.sleep") as sleep:
                with self.assertRaises(ChunkedEncodingError):
                    baixar(Sessao(), url, destino)
        self.assertEqual(get.call_count, 6)
        self.assertEqual([c.args[0] for c in sleep.call_args_list], [5, 10, 20, 40, 60])
        self.assertFalse(destino.exists())
        self.assertFalse(destino.with_name(destino.name + ".part").exists())
        self.assertFalse(destino.with_name(destino.name + ".download.json").exists())

    def test_falha_nao_parece_sucesso_e_outros_recursos_continuam(self):
        recursos = descobrir_recursos(pagina(grupos=("ca",)), 2021, 2021, ("ca",))
        sessao = Sessao(falha=recursos[0].url)
        with patch("src.coleta.criar_sessao", return_value=sessao), patch("src.coleta.time.sleep"):
            with self.assertRaisesRegex(RuntimeError, "incompleta"):
                executar(self.raiz, 2021, 2021, ("ca",))
        resumo = json.loads((self.raiz / "data/bronze/anp/metadados/ultima_execucao.json").read_text())
        self.assertEqual(resumo["recursos_com_erro"], 1)
        self.assertEqual(resumo["recursos_concluidos"], 1)


if __name__ == "__main__":
    unittest.main()
