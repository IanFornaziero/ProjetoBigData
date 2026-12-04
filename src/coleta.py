"""Coleta ANP -> bronze, para uso no Colab. Não faz limpeza de dados.

Dependências: requests, beautifulsoup4, pyarrow. pandas é usado só no notebook.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import shutil
import time
import unicodedata
import zipfile
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote, urljoin, urlparse

import pyarrow as pa
import pyarrow.parquet as pq
import requests
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

PAGINA = (
    "https://www.gov.br/anp/pt-br/centrais-de-conteudo/"
    "dados-abertos/serie-historica-de-precos-de-combustiveis"
)
VERSAO = "1"
LOG = logging.getLogger("coleta_anp")
COLUNAS_TECNICAS = {
    "_bronze_registro": pa.int64(),
    "_bronze_campos_excedentes": pa.list_(pa.string()),
    "_bronze_erro_estrutura": pa.string(),
}


@dataclass(frozen=True)
class Recurso:
    grupo: str
    ano: int
    semestre: int
    url: str

    @property
    def id(self):
        return f"{self.grupo}-{self.ano}-{self.semestre:02d}"


def agora():
    return datetime.now(timezone.utc).isoformat()


def sha256(arquivo):
    digest = hashlib.sha256()
    with Path(arquivo).open("rb") as entrada:
        for bloco in iter(lambda: entrada.read(1024 * 1024), b""):
            digest.update(bloco)
    return digest.hexdigest()


def salvar_json(caminho, dados):
    caminho = Path(caminho)
    caminho.parent.mkdir(parents=True, exist_ok=True)
    temporario = caminho.with_name(caminho.name + ".part")
    temporario.write_text(
        json.dumps(dados, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    temporario.replace(caminho)


def ler_json(caminho):
    try:
        return json.loads(Path(caminho).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def criar_sessao():
    sessao = requests.Session()
    repeticoes = Retry(
        total=4, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"], respect_retry_after_header=True,
    )
    sessao.mount("https://", HTTPAdapter(max_retries=repeticoes))
    sessao.headers["User-Agent"] = "ProjetoAcademico-ColetaANP/1.0"
    return sessao


def normalizar_rotulo(texto):
    # Só para localizar links; nunca aplicado aos dados da ANP.
    return " ".join(
        "".join(c for c in unicodedata.normalize("NFKD", texto)
                if not unicodedata.combining(c)).lower().split()
    )


def descobrir_recursos(html, ano_inicio=2021, ano_fim=2025, grupos=("ca",)):
    """Usa os rótulos da página: os nomes de arquivo não são uniformes."""
    import re

    if ano_inicio > ano_fim or not grupos or set(grupos) != {"ca"}:
        raise ValueError("Recorte inválido: informe anos crescentes e somente o grupo ca.")
    soup = BeautifulSoup(html, "html.parser")
    conteudo = soup.select_one("#parent-fieldname-text") or soup
    semestrais, grupo = False, None
    encontrados = {}
    for tag in conteudo.find_all(["h2", "h3", "a"]):
        rotulo = normalizar_rotulo(tag.get_text(" ", strip=True))
        if tag.name == "h2":
            semestrais = "dados semanais agrupados por semestre" in rotulo
            grupo = None
        elif tag.name == "h3":
            grupo = {"combustiveis automotivos": "ca"}.get(rotulo)
        elif semestrais and grupo in grupos:
            periodo = re.search(r"([12])\s*[º°o]?\s*semestre\s+de\s+(\d{4})", rotulo)
            if not periodo:
                continue
            semestre, ano = map(int, periodo.groups())
            if not ano_inicio <= ano <= ano_fim:
                continue
            url = urljoin(PAGINA, tag.get("href", ""))
            if urlparse(url).scheme != "https" or not urlparse(url).path.lower().endswith((".csv", ".zip")):
                raise ValueError(f"Formato inesperado no link: {url}")
            chave = (grupo, ano, semestre)
            if chave in encontrados and encontrados[chave].url != url:
                raise ValueError(f"Mais de uma URL para o período {chave}; revisar a página.")
            encontrados[chave] = Recurso(grupo, ano, semestre, url)
    esperados = {(g, a, s) for g in grupos for a in range(ano_inicio, ano_fim + 1)
                 for s in (1, 2)}
    faltantes = esperados - encontrados.keys()
    if faltantes:
        raise ValueError(f"Semestres ausentes na página: {sorted(faltantes)}")
    return [encontrados[k] for k in sorted(esperados)]


def baixar(sessao, url, destino, tentativas=6, timeout=(20, 180)):
    """Download atômico, com repetição também de falhas durante o streaming."""
    if tentativas < 1:
        raise ValueError("tentativas deve ser positivo.")
    destino = Path(destino)
    destino.parent.mkdir(parents=True, exist_ok=True)
    recibo = destino.with_name(destino.name + ".download.json")
    anterior = ler_json(recibo)
    if (destino.is_file() and anterior and anterior.get("url") == url
            and anterior.get("sha256") == sha256(destino)):
        LOG.info("Download já verificado: %s", destino.name)
        return anterior
    parcial = destino.with_name(destino.name + ".part")
    for tentativa in range(tentativas):
        try:
            with sessao.get(url, stream=True, timeout=timeout) as resposta:
                resposta.raise_for_status()
                tipo = resposta.headers.get("Content-Type", "").lower()
                if "text/html" in tipo:
                    raise ValueError(f"Recebido HTML em vez do arquivo: {url}")
                with parcial.open("wb") as saida:
                    for bloco in resposta.iter_content(1024 * 1024):
                        saida.write(bloco)
                if parcial.stat().st_size == 0:
                    raise ValueError(f"Arquivo vazio: {url}")
                if not resposta.headers.get("Content-Encoding"):
                    tamanho = resposta.headers.get("Content-Length")
                    if tamanho and int(tamanho) != parcial.stat().st_size:
                        raise ValueError(f"Download incompleto: {url}")
                meta = {
                    "url": url, "url_final": resposta.url, "download_utc": agora(),
                    "sha256": sha256(parcial), "bytes": parcial.stat().st_size,
                    "etag": resposta.headers.get("ETag"),
                    "last_modified": resposta.headers.get("Last-Modified"),
                }
            parcial.replace(destino)
            salvar_json(recibo, meta)
            return meta
        except (requests.RequestException, ValueError) as erro:
            parcial.unlink(missing_ok=True)
            if tentativa == tentativas - 1:
                LOG.error("Download falhou após %s tentativas: %s", tentativas, url)
                raise
            espera = min(5 * 2 ** tentativa, 60)
            LOG.warning(
                "Download interrompido (%s/%s): %s. Nova tentativa em %ss, "
                "reiniciando o arquivo: %s",
                tentativa + 1, tentativas, type(erro).__name__, espera, url,
            )
            time.sleep(espera)


def preparar_csvs(arquivo, pasta):
    """Mantém o ZIP original; extrai apenas CSVs, sem usar caminhos do ZIP."""
    arquivo, pasta = Path(arquivo), Path(pasta)
    if arquivo.suffix.lower() != ".zip":
        return [(arquivo.name, arquivo)]
    pasta.mkdir(parents=True, exist_ok=True)
    resultado = []
    with zipfile.ZipFile(arquivo) as pacote:
        membros = [i for i in pacote.infolist()
                   if not i.is_dir() and i.filename.lower().endswith(".csv")]
        if not membros or len({i.filename for i in membros}) != len(membros):
            raise ValueError("ZIP sem CSVs ou com nomes de membros duplicados.")
        for membro in membros:
            # Nome local derivado por hash; não permite path traversal.
            nome = hashlib.sha256(membro.filename.encode()).hexdigest()[:20] + ".csv"
            destino = pasta / nome
            parcial = destino.with_suffix(".csv.part")
            try:
                with pacote.open(membro) as entrada, parcial.open("wb") as saida:
                    shutil.copyfileobj(entrada, saida, length=1024 * 1024)
                # Ler o membro até o fim também verifica seu CRC pelo zipfile.
                parcial.replace(destino)
            finally:
                parcial.unlink(missing_ok=True)
            resultado.append((membro.filename, destino))
    return resultado


def detectar_encoding(caminho):
    # Testa o arquivo inteiro, não só o cabeçalho. Nunca usa errors='replace'.
    try:
        with Path(caminho).open(encoding="utf-8-sig", errors="strict") as entrada:
            while entrada.read(1024 * 1024):
                pass
        return "utf-8-sig"
    except UnicodeDecodeError:
        return "latin-1"


def converter_csv(caminho, destino, proveniencia, tamanho_lote=50_000):
    """Campos originais como string; vazios, espaços e duplicados preservados.

    Linhas com campos a mais/menos também viram registros, com anotação técnica.
    Aspas que tornam o CSV ilegível interrompem a conversão, sem apagar o bruto.
    """
    if tamanho_lote < 1:
        raise ValueError("tamanho_lote deve ser positivo.")
    caminho, destino = Path(caminho), Path(destino)
    encoding = detectar_encoding(caminho)
    destino.parent.mkdir(parents=True, exist_ok=True)
    parcial = destino.with_name(destino.name + ".part")
    inicio = time.perf_counter()
    total, irregulares = 0, 0
    csv.field_size_limit(16 * 1024 * 1024)
    try:
        with caminho.open(encoding=encoding, errors="strict", newline="") as entrada:
            leitor = csv.reader(entrada, delimiter=";", strict=True)
            cabecalho = next(leitor, None)
            if not cabecalho or len(cabecalho) != len(set(cabecalho)):
                raise ValueError("Cabeçalho vazio ou com nomes repetidos; bruto preservado.")
            if set(cabecalho) & COLUNAS_TECNICAS.keys():
                raise ValueError("Colisão entre cabeçalho e colunas técnicas.")
            schema = pa.schema(
                [(c, pa.string()) for c in cabecalho] + list(COLUNAS_TECNICAS.items()),
                metadata={b"anp_proveniencia": json.dumps(
                    {**proveniencia, "encoding": encoding, "versao_conversor": VERSAO},
                    ensure_ascii=False,
                ).encode("utf-8")},
            )
            n = len(cabecalho)
            lote = [[] for _ in range(n + len(COLUNAS_TECNICAS))]

            def gravar(writer):
                writer.write_table(pa.Table.from_arrays(
                    [pa.array(valores, type=campo.type)
                     for valores, campo in zip(lote, schema)], schema=schema,
                ))
                for valores in lote:
                    valores.clear()

            with pq.ParquetWriter(parcial, schema, compression="snappy") as writer:
                for total, campos in enumerate(leitor, start=1):
                    erro = ""
                    if len(campos) != n:
                        erro = f"esperados={n};recebidos={len(campos)}"
                        irregulares += 1
                    for i in range(n):
                        lote[i].append(campos[i] if i < len(campos) else None)
                    lote[n].append(total)
                    lote[n + 1].append(campos[n:])
                    lote[n + 2].append(erro)
                    if len(lote[0]) >= tamanho_lote:
                        gravar(writer)
                if lote[0]:
                    gravar(writer)
        if pq.ParquetFile(parcial).metadata.num_rows != total:
            raise RuntimeError("A quantidade de registros não confere após a conversão.")
        parcial.replace(destino)
    except csv.Error as erro:
        raise ValueError(f"CSV ilegível perto da linha física {leitor.line_num}: {erro}") from erro
    finally:
        parcial.unlink(missing_ok=True)
    return {
        "encoding": encoding, "linhas": total, "colunas_origem": cabecalho,
        "numero_colunas_origem": len(cabecalho), "linhas_estrutura_irregular": irregulares,
        "csv_bytes": caminho.stat().st_size, "parquet_bytes": destino.stat().st_size,
        "conversao_segundos": time.perf_counter() - inicio,
        "parquet_sha256": sha256(destino),
    }


def benchmark(csv_path, parquet_path, encoding, repeticoes=3):
    """Leitura integral em lotes; não carrega o conjunto completo em RAM.

    Mede parsing CSV (csv.reader) e decodificação Parquet (Arrow), sem converter
    para pandas. Tempos de CPU/cache/armazenamento influenciam a comparação.
    """
    resultado = {"repeticoes": repeticoes, "metodo": "leitura_integral_em_lotes"}
    for formato in ("csv", "parquet"):
        tempos, contagens = [], []
        for _ in range(repeticoes):
            inicio, linhas = time.perf_counter(), 0
            if formato == "csv":
                with Path(csv_path).open(encoding=encoding, newline="") as entrada:
                    leitor = csv.reader(entrada, delimiter=";", strict=True)
                    next(leitor)
                    linhas = sum(1 for _ in leitor)
            else:
                arquivo = pq.ParquetFile(parquet_path)
                for lote in arquivo.iter_batches(batch_size=50_000):
                    linhas += lote.num_rows
            tempos.append(time.perf_counter() - inicio)
            contagens.append(linhas)
        resultado[formato + "_segundos"] = tempos
        resultado[formato + "_linhas"] = contagens
    if resultado["csv_linhas"] != resultado["parquet_linhas"]:
        raise RuntimeError("Benchmark: quantidade de linhas diferente entre formatos.")
    return resultado


def executar(raiz=".", ano_inicio=2021, ano_fim=2025, grupos=("ca",),
             tamanho_lote=50_000, medir_leitura=False):
    raiz = Path(raiz).resolve()
    bronze = raiz / "data/bronze/anp"
    metadados = bronze / "metadados"
    metadados.mkdir(parents=True, exist_ok=True)
    execucao = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    pasta_execucao = metadados / "execucoes" / execucao
    pasta_execucao.mkdir(parents=True, exist_ok=True)
    manifesto = []
    with criar_sessao() as sessao:
        resposta = sessao.get(PAGINA, timeout=(20, 180))
        resposta.raise_for_status()
        (pasta_execucao / "pagina_anp.html").write_bytes(resposta.content)
        recursos = descobrir_recursos(resposta.content, ano_inicio, ano_fim, grupos)
        soup = BeautifulSoup(resposta.content, "html.parser")
        licenca = soup.select_one('a[rel~="license"]')
        fonte = {
            "pagina": PAGINA, "consulta_utc": agora(),
            "licenca_site_texto": licenca.get_text(" ", strip=True) if licenca else None,
            "licenca_site_url": licenca.get("href") if licenca else None,
            "nota_licenca": "Declaração do rodapé do site; não é licença específica do dataset.",
        }
        salvar_json(pasta_execucao / "fonte.json", fonte)
        salvar_json(pasta_execucao / "recursos.json", [asdict(r) for r in recursos])
        # Guarda também a documentação oficial que estava disponível na coleta.
        conteudo = soup.select_one("#parent-fieldname-text") or soup
        for link in conteudo.find_all("a", href=True):
            if normalizar_rotulo(link.get_text(" ", strip=True)) == "metadados":
                baixar(sessao, urljoin(PAGINA, link["href"]), metadados / "metadados_anp.pdf")
                break
        for recurso in recursos:
            entrada = {**asdict(recurso), "recurso_id": recurso.id, "status": "iniciado",
                       "csvs": [], "execucao_utc": agora()}
            manifesto.append(entrada)
            try:
                LOG.info("Coletando %s", recurso.id)
                nome = Path(unquote(urlparse(recurso.url).path)).name
                origem = bronze / "originais" / recurso.id / nome
                download = baixar(sessao, recurso.url, origem)
                entrada.update({"download": download, "arquivo_original": str(origem)})
                csvs = preparar_csvs(origem, bronze / "csv" / recurso.id)
                for membro, csv_path in csvs:
                    chave = hashlib.sha256(membro.encode()).hexdigest()[:20]
                    destino = (bronze / "parquet" / f"grupo={recurso.grupo}"
                               / f"ano={recurso.ano}" / f"semestre={recurso.semestre}"
                               / f"{chave}.parquet")
                    recibo = metadados / "conversoes" / f"{recurso.id}-{chave}.json"
                    hash_csv = sha256(csv_path)
                    anterior = ler_json(recibo)
                    contexto = {**asdict(recurso), "membro_zip_ou_csv": membro,
                                "csv_sha256": hash_csv, "origem_sha256": download["sha256"],
                                "download_utc": download["download_utc"]}
                    if (anterior and anterior.get("versao") == VERSAO
                            and anterior.get("csv_sha256") == hash_csv and destino.is_file()
                            and anterior.get("parquet_sha256") == sha256(destino)):
                        dados = anterior
                        LOG.info("Parquet já verificado: %s / %s", recurso.id, membro)
                    else:
                        dados = {**contexto, **converter_csv(
                            csv_path, destino, contexto, tamanho_lote),
                            "versao": VERSAO, "convertido_utc": agora()}
                        salvar_json(recibo, dados)
                    item = {**dados, "csv_local": str(csv_path), "parquet_local": str(destino)}
                    if medir_leitura:
                        item["benchmark"] = benchmark(csv_path, destino, dados["encoding"])
                    entrada["csvs"].append(item)
                entrada["status"] = "concluido"
            except Exception as erro:
                LOG.exception("Falha em %s; a execução pode ser retomada.", recurso.id)
                entrada.update({"status": "erro", "erro": f"{type(erro).__name__}: {erro}"})
            salvar_json(pasta_execucao / "manifesto.json", manifesto)
    resumo = resumir(manifesto, ano_inicio, ano_fim, grupos)
    salvar_json(pasta_execucao / "resumo.json", resumo)
    exportar_tabela(pasta_execucao / "metadados.csv", manifesto)
    salvar_json(metadados / "ultima_execucao.json", {"pasta": str(pasta_execucao), **resumo})
    LOG.info("Resumo: %s", json.dumps(resumo, ensure_ascii=False))
    if resumo["recursos_com_erro"]:
        raise RuntimeError(f"Coleta incompleta. Consulte {pasta_execucao / 'manifesto.json'}")
    return {"pasta_metadados": str(pasta_execucao), **resumo}


def resumir(manifesto, ano_inicio, ano_fim, grupos):
    completos = [r for r in manifesto if r["status"] == "concluido"]
    csvs = [c for r in completos for c in r["csvs"]]
    linhas = sum(c["linhas"] for c in csvs)
    csv_bytes = sum(c["csv_bytes"] for c in csvs)
    parquet_bytes = sum(c["parquet_bytes"] for c in csvs)
    return {
        "ano_inicio": ano_inicio, "ano_fim": ano_fim, "grupos": list(grupos),
        "criterio_recorte": "ano e semestre declarados nos links oficiais; sem filtro por linha",
        "recursos_esperados": len(manifesto), "recursos_concluidos": len(completos),
        "recursos_com_erro": len(manifesto) - len(completos),
        "arquivos_csv": len(csvs), "arquivos_parquet": len(csvs), "linhas": linhas,
        "linhas_estrutura_irregular": sum(c["linhas_estrutura_irregular"] for c in csvs),
        "download_bytes": sum(r["download"]["bytes"] for r in completos),
        "csv_bytes": csv_bytes, "parquet_bytes": parquet_bytes,
        "reducao_percentual_csv_parquet": 100 * (1 - parquet_bytes / csv_bytes) if csv_bytes else None,
        "minimo_5_milhoes_atingido": linhas >= 5_000_000,
        "nota_volume": "Contagem de registros, incluindo duplicados e linhas irregulares; não é contagem de entidades únicas.",
    }


def exportar_tabela(destino, manifesto):
    campos = ["recurso_id", "grupo", "ano", "semestre", "url", "status", "erro",
              "download_utc", "origem_sha256", "membro_zip_ou_csv", "encoding", "linhas",
              "numero_colunas_origem", "linhas_estrutura_irregular", "csv_bytes",
              "parquet_bytes", "conversao_segundos", "csv_local", "parquet_local"]
    with Path(destino).open("w", encoding="utf-8", newline="") as saida:
        writer = csv.DictWriter(saida, fieldnames=campos, extrasaction="ignore")
        writer.writeheader()
        for recurso in manifesto:
            for item in recurso["csvs"] or [{}]:
                writer.writerow({**recurso, **item})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raiz", default=".")
    parser.add_argument("--ano-inicio", type=int, default=2021)
    parser.add_argument("--ano-fim", type=int, default=2025)
    parser.add_argument("--grupos", nargs="+", choices=["ca"], default=["ca"])
    parser.add_argument("--tamanho-lote", type=int, default=50_000)
    parser.add_argument("--medir-leitura", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    executar(args.raiz, args.ano_inicio, args.ano_fim, args.grupos,
             args.tamanho_lote, args.medir_leitura)


if __name__ == "__main__":
    main()
