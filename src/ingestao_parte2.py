"""Parte 2 / etapa 1: coleta histórica ANP, inventário e Bronze original no HDFS."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import re
import subprocess
import sys
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

from src.coleta import (PAGINA, baixar, criar_sessao, descobrir_recursos,
                        detectar_encoding, ler_json, preparar_csvs, salvar_json, sha256)

LOG = logging.getLogger('parte2.ingestao')
ANO_INICIO = 2004
ANO_FIM = 2025
META_LINHAS = 50_000_000


class _LinhasRegistro:
    """Guarda apenas as linhas físicas consumidas pelo registro CSV atual."""
    def __init__(self, entrada):
        self.entrada = iter(entrada)
        self.linha = 0
        self.consumidas = []

    def __iter__(self):
        return self

    def __next__(self):
        texto = next(self.entrada)
        self.linha += 1
        self.consumidas.append(texto)
        return texto


def contar_csv(caminho):
    encoding = detectar_encoding(caminho)
    csv.field_size_limit(16*1024*1024)
    with Path(caminho).open(encoding=encoding, newline='') as entrada:
        fonte = _LinhasRegistro(entrada)
        leitor = csv.reader(fonte, delimiter=';', strict=True)
        colunas = next(leitor, None)
        if not colunas:
            raise ValueError('CSV sem cabeçalho.')
        total = irregulares = vazias = aspas = 0
        amostras = []
        while True:
            fonte.consumidas.clear()
            inicio = fonte.linha + 1
            try:
                campos = next(leitor)
            except StopIteration:
                break
            except csv.Error as erro:
                # Recupera somente fechamento de aspas seguido de texto inesperado.
                # Aspas abertas até EOF e limites excedidos continuam sendo falhas:
                # nesses casos não é seguro afirmar quantos registros existem.
                if 'expected after' not in str(erro):
                    raise csv.Error(f'{caminho}: linhas físicas {inicio}-{fonte.linha}: {erro}') from erro
                recuperados = list(csv.reader(fonte.consumidas, delimiter=';', strict=False))
                if len(recuperados) != 1:
                    raise csv.Error(f'{caminho}: recuperação ambígua nas linhas {inicio}-{fonte.linha}') from erro
                campos = recuperados[0]
                aspas += 1
                if len(amostras) < 10:
                    amostras.append({'linha_inicio':inicio,'linha_fim':fonte.linha,'erro':str(erro)})
                leitor = csv.reader(fonte, delimiter=';', strict=True)
            total += 1
            irregulares += len(campos) != len(colunas)
            vazias += not any(c.strip() for c in campos)
    if aspas:
        LOG.warning('%s: %s registros com aspas irregulares contados em modo tolerante; original preservado.', caminho, aspas)
    return {'linhas':total-vazias,'registros_csv':total,'linhas_vazias':vazias,
            'colunas':colunas,'encoding':encoding,'versao_contagem':3,
            'registros_aspas_irregulares':aspas,'amostras_aspas_irregulares':amostras,
            'linhas_estrutura_irregular':irregulares}


def coletar(raiz='.', ano_inicio=ANO_INICIO, ano_fim=ANO_FIM):
    """Não modifica o manifesto da Parte 1 nem limpa os arquivos originais."""
    raiz=Path(raiz).resolve()
    bronze=raiz/'data/bronze/anp'
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    saida=raiz/'reports/parte2/coleta'/stamp
    saida.mkdir(parents=True,exist_ok=True)
    manifesto=[]
    with criar_sessao() as sessao:
        resposta=sessao.get(PAGINA,timeout=(20,180)); resposta.raise_for_status()
        (saida/'pagina_anp.html').write_bytes(resposta.content)
        recursos=descobrir_recursos(resposta.content,ano_inicio,ano_fim,('ca',))
        salvar_json(saida/'recursos.json',[asdict(r) for r in recursos])
        for indice,r in enumerate(recursos,1):
            LOG.info('Recurso %s/%s: %s',indice,len(recursos),r.id)
            item={**asdict(r),'recurso_id':r.id,'status':'iniciado','csvs':[]}
            manifesto.append(item)
            try:
                nome=Path(r.url.split('/')[-1]).name
                original=bronze/'originais'/r.id/nome
                download=baixar(sessao,r.url,original)
                item.update(arquivo_original=str(original),download=download)
                for membro,caminho in preparar_csvs(original,bronze/'csv'/r.id):
                    digest=sha256(caminho)
                    chave=hashlib.sha256(membro.encode()).hexdigest()[:20]
                    cache=bronze/'metadados/contagens_parte2'/f'{r.id}-{chave}.json'
                    anterior=ler_json(cache)
                    if (not anterior or anterior.get('csv_sha256')!=digest
                            or anterior.get('versao_contagem') not in (2,3)):
                        anterior={**contar_csv(caminho),'csv_sha256':digest}
                    # A versão 2 só concluía arquivos aceitos pelo parser estrito.
                    anterior.setdefault('registros_aspas_irregulares',0)
                    anterior.setdefault('amostras_aspas_irregulares',[])
                    salvar_json(cache,anterior)
                    item['csvs'].append({k:anterior[k] for k in
                        ('linhas','registros_csv','linhas_vazias','colunas','encoding','linhas_estrutura_irregular',
                         'registros_aspas_irregulares','amostras_aspas_irregulares','csv_sha256')})
                    item['csvs'][-1].update(membro=membro,csv_local=str(caminho))
                item['status']='concluido'
            except Exception as erro:
                item.update(status='erro',erro=f'{type(erro).__name__}: {erro}')
                LOG.exception('Falha em %s; outros recursos serão tentados.',r.id)
            salvar_json(saida/'manifesto.json',manifesto)
    completos=[r for r in manifesto if r['status']=='concluido']
    linhas=sum(c['linhas'] for r in completos for c in r['csvs'])
    erros=len(manifesto)-len(completos)
    resumo={'status':'coleta_incompleta' if erros else 'coleta_concluida',
            'manifesto':str(saida/'manifesto.json'),'ano_inicio':ano_inicio,'ano_fim':ano_fim,
            'recursos_esperados':len(recursos),'recursos_concluidos':len(completos),'recursos_com_erro':erros,
            'linhas':linhas,'meta_linhas':META_LINHAS,'meta_atingida':not erros and linhas>=META_LINHAS,
            'linhas_vazias_excluidas_da_meta':sum(c['linhas_vazias'] for r in completos for c in r['csvs']),
            'linhas_faltantes':max(0,META_LINHAS-linhas),
            'bytes_originais':sum(r['download']['bytes'] for r in completos),
            'nota':'Contagem de registros lógicos originais não vazios, sem cabeçalho; sem duplicação artificial nem soma de períodos sobrepostos. Arquivos brutos permanecem intactos.'}
    salvar_json(saida/'resumo.json',resumo)
    salvar_json(raiz/'reports/parte2/ultima_coleta.json',resumo)
    if erros:
        raise RuntimeError(f'Coleta incompleta: consulte {saida}.')
    if not resumo['meta_atingida']:
        LOG.warning('Foram contadas %s linhas; faltam %s para a meta de 50 milhões.',linhas,resumo['linhas_faltantes'])
    return resumo


def comando(args, timeout=300):
    r=subprocess.run(args,capture_output=True,text=True,encoding='utf-8',errors='replace',timeout=timeout)
    if r.returncode:
        raise RuntimeError(f'Falha ({r.returncode}) em {args[0:3]}: {r.stderr[-2000:]}')
    return r.stdout


def validar_destino(caminho):
    p=PurePosixPath(caminho)
    if not p.is_absolute() or '..' in p.parts or not str(p).startswith('/datalake/bronze/anp/'):
        raise ValueError('Use um diretório de execução dentro de /datalake/bronze/anp/.')
    return str(p)


def ingerir_hdfs(manifesto, raiz='.', destino=None):
    """Copia bytes originais; manifesto e recibo de ingestão são arquivos separados."""
    raiz=Path(raiz).resolve(); manifesto=Path(manifesto)
    dados=json.loads(manifesto.read_text(encoding='utf-8'))
    if not dados or any(r['status']!='concluido' for r in dados):
        raise ValueError('Todos os recursos do manifesto devem estar concluídos.')
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    destino=validar_destino(destino or f'/datalake/bronze/anp/ingestao={stamp}')
    rel=raiz/'reports/parte2/hdfs'/stamp; rel.mkdir(parents=True,exist_ok=True)
    comando(['hdfs','dfsadmin','-safemode','wait'],timeout=180)
    comando(['hdfs','dfs','-mkdir','-p',destino])
    registros=[]
    for recurso in dados:
        origem=Path(recurso['arquivo_original'])
        if not origem.is_file():
            origem=raiz/'data/bronze/anp/originais'/recurso['recurso_id']/origem.name
        if not origem.is_file() or sha256(origem)!=recurso['download']['sha256']:
            raise ValueError('Arquivo original ausente ou hash divergente: '+str(origem))
        pasta=f"{destino}/ano={int(recurso['ano'])}/semestre={int(recurso['semestre'])}"
        comando(['hdfs','dfs','-mkdir','-p',pasta])
        alvo=pasta+'/'+origem.name
        # -put sem -f: não sobrescreve arquivos da bronze.
        comando(['hdfs','dfs','-put',str(origem),alvo],timeout=1800)
        tamanho=int(comando(['hdfs','dfs','-stat','%b',alvo]).strip())
        if tamanho!=origem.stat().st_size:
            raise RuntimeError('Tamanho HDFS difere do original: '+alvo)
        registros.append({**recurso,'hdfs_arquivo':alvo,'ingestao_utc':datetime.now(timezone.utc).isoformat()})
        salvar_json(rel/'manifesto_hdfs.json',registros)
    linhas=sum(c['linhas'] for r in dados for c in r['csvs'])
    comando(['hdfs','dfs','-mkdir','-p',destino+'/_metadados'])
    comando(['hdfs','dfs','-put',str(rel/'manifesto_hdfs.json'),destino+'/_metadados/manifesto_hdfs.json'])
    comando(['hdfs','dfs','-setrep','-w','2',destino],timeout=300)
    fsck=comando(['hdfs','fsck',destino,'-files','-blocks','-locations'],timeout=300)
    (rel/'fsck.txt').write_text(fsck,encoding='utf-8')
    for nome,args in {'distribuicao.txt':['hdfs','dfsadmin','-report'],
                      'tamanho.txt':['hdfs','dfs','-du','-s',destino],
                      'contagem.txt':['hdfs','dfs','-count',destino]}.items():
        (rel/nome).write_text(comando(args),encoding='utf-8')
    blocos=re.search(r'Total blocks \(validated\):\s*(\d+)',fsck)
    sub_replicados=re.search(r'Under-replicated blocks:\s*(\d+)',fsck)
    saudavel='HEALTHY' in fsck and 'CORRUPT' not in fsck
    if not saudavel or not sub_replicados or int(sub_replicados[1])!=0:
        raise RuntimeError('HDFS não confirmou blocos saudáveis com duas réplicas; consulte fsck.txt.')
    salvar_json(rel/'resumo.json',{'status':'hdfs_concluido','destino':destino,'arquivos':len(registros),
        'linhas':linhas,'meta_linhas':META_LINHAS,'meta_atingida':linhas>=META_LINHAS,
        'arquivos_metadados':1,'blocos':int(blocos[1]) if blocos else None,
        'replicacao_solicitada':2,'blocos_sub_replicados':0,
        'observacao':'Réplicas HDFS e CSVs extraídos do ZIP não são somados como novas observações.'})
    return {'destino':destino,'relatorios':str(rel),'linhas':linhas,'meta_atingida':linhas>=META_LINHAS}


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('acao',choices=['coletar','hdfs'])
    p.add_argument('--raiz',default='.')
    p.add_argument('--ano-inicio',type=int,default=ANO_INICIO)
    p.add_argument('--ano-fim',type=int,default=ANO_FIM)
    p.add_argument('--manifesto'); p.add_argument('--destino')
    a=p.parse_args(); logging.basicConfig(level=logging.INFO,format='%(asctime)s %(message)s')
    if a.acao=='coletar':
        r=coletar(a.raiz,a.ano_inicio,a.ano_fim)
    else:
        if not a.manifesto:
            p.error('--manifesto é obrigatório para HDFS')
        r=ingerir_hdfs(a.manifesto,a.raiz,a.destino)
    print(json.dumps(r,ensure_ascii=False,indent=2))
    if not r['meta_atingida']:
        sys.exit(3)  # Dados preservados; o requisito de volume ainda está pendente.
