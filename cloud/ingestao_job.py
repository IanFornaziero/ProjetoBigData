"""Executa dentro do cluster gerenciado: originais GCS -> HDFS e auditoria real."""
import argparse
import hashlib
import json
import re
import subprocess
import tempfile
from datetime import datetime,timezone
from pathlib import Path

from pyspark.sql import SparkSession


def cmd(args,timeout=300,incluir_stderr=False):
    r=subprocess.run(args,text=True,capture_output=True,timeout=timeout)
    if r.returncode:
        raise RuntimeError(f'Comando falhou: {args[:3]}: {r.stderr[-2000:]}')
    return r.stdout+r.stderr if incluir_stderr else r.stdout


def executar(manifesto,relatorios):
    if not manifesto.startswith('gs://') or not relatorios.startswith('gs://'):
        raise ValueError('Informe caminhos gs:// do próprio projeto.')
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    alvo='/datalake/bronze/anp/ingestao='+stamp
    spark=SparkSession.builder.appName('ANP-Parte2-Ingestao-Gerenciada').getOrCreate()
    with tempfile.TemporaryDirectory(prefix='anp_ingestao_') as tmp:
        pasta=Path(tmp); evidencias=pasta/'evidencias'; evidencias.mkdir()
        try:
            if spark.sparkContext.master!='yarn':
                raise RuntimeError('Esta etapa exige Spark sobre YARN com HDFS.')
            cmd(['hadoop','fs','-copyToLocal',manifesto,str(pasta/'manifesto.json')])
            registros=json.loads((pasta/'manifesto.json').read_text(encoding='utf-8'))
            if not registros or any(r.get('status')!='concluido' for r in registros):
                raise ValueError('Manifesto de coleta incompleto.')
            cmd(['hdfs','dfsadmin','-safemode','wait'])
            cmd(['hdfs','dfs','-mkdir','-p',alvo])
            for i,r in enumerate(registros,1):
                origem=pasta/'original.bin'
                print(f'GCS -> HDFS: recurso {i}/{len(registros)} {r["recurso_id"]}',flush=True)
                cmd(['hadoop','fs','-copyToLocal',r['gcs_arquivo'],str(origem)],timeout=1800)
                digest=hashlib.sha256()
                with origem.open('rb') as entrada:
                    for bloco in iter(lambda:entrada.read(8*1024*1024),b''):
                        digest.update(bloco)
                if digest.hexdigest()!=r['download']['sha256']:
                    raise ValueError('Hash do objeto diverge da fonte: '+r['recurso_id'])
                nome=Path(r['arquivo_original']).name
                if '/' in nome or '\\' in nome or nome in ('.','..'):
                    raise ValueError('Nome de arquivo inválido no manifesto.')
                destino=f"{alvo}/ano={int(r['ano'])}/semestre={int(r['semestre'])}"
                cmd(['hdfs','dfs','-mkdir','-p',destino])
                cmd(['hdfs','dfs','-put',str(origem),destino+'/'+nome],timeout=1800)
                if int(cmd(['hdfs','dfs','-stat','%b',destino+'/'+nome]).strip())!=origem.stat().st_size:
                    raise ValueError('Tamanho HDFS divergente.')
                origem.unlink()
                r.update(hdfs_arquivo=destino+'/'+nome,ingestao_utc=datetime.now(timezone.utc).isoformat())
            metadados=evidencias/'manifesto_hdfs.json'
            metadados.write_text(json.dumps(registros,ensure_ascii=False,indent=2),encoding='utf-8')
            cmd(['hdfs','dfs','-mkdir','-p',alvo+'/_metadados'])
            cmd(['hdfs','dfs','-put',str(metadados),alvo+'/_metadados/manifesto_hdfs.json'])
            cmd(['hdfs','dfs','-setrep','-w','2',alvo],timeout=600)
            fsck=cmd(['hdfs','fsck',alvo,'-files','-blocks','-locations'])
            (evidencias/'fsck.txt').write_text(fsck,encoding='utf-8')
            abaixo=re.search(r'Under-replicated blocks:\s*(\d+)',fsck)
            if 'HEALTHY' not in fsck or not abaixo or int(abaixo[1]):
                raise RuntimeError('HDFS não confirmou saúde e replicação; consulte fsck.')
            for nome,args in {
                'hadoop.txt':['hadoop','version'],'java.txt':['java','-version'],
                'distribuicao.txt':['hdfs','dfsadmin','-report'],'yarn_nodes.txt':['yarn','node','-list','-all'],
                'tamanho.txt':['hdfs','dfs','-du','-s',alvo],
                'contagem.txt':['hdfs','dfs','-count',alvo]}.items():
                (evidencias/nome).write_text(cmd(args,incluir_stderr=True),encoding='utf-8')
            prova=spark.range(1000).repartition(4).count()
            if prova!=1000:
                raise ValueError('Teste técnico Spark não confere.')
            linhas=sum(c['linhas'] for r in registros for c in r['csvs'])
            blocos=re.search(r'Total blocks \(validated\):\s*(\d+)',fsck)
            resultado={'status':'ingestao_concluida','destino_hdfs':alvo,'linhas':linhas,
                'meta_atingida':linhas>=50_000_000,'linhas_faltantes':max(0,50_000_000-linhas),
                'etapa1_volume_atendido':linhas>=50_000_000,'arquivos_originais':len(registros),
                'blocos':int(blocos[1]) if blocos else None,'replicacao':2,
                'spark':spark.version,'master':spark.sparkContext.master,'application_id':spark.sparkContext.applicationId,
                'teste_tecnico':prova,'nota':'Linhas do teste Spark e réplicas não integram a meta de observações reais.'}
            (evidencias/'resumo.json').write_text(json.dumps(resultado,ensure_ascii=False,indent=2),encoding='utf-8')
            return resultado
        except Exception as erro:
            (evidencias/'erro.txt').write_text(f'{type(erro).__name__}: {erro}',encoding='utf-8')
            raise
        finally:
            # Evidências e originais GCS sobrevivem à exclusão do cluster; HDFS não.
            try:
                cmd(['hadoop','fs','-mkdir','-p',relatorios])
                for p in evidencias.iterdir():
                    cmd(['hadoop','fs','-put','-f',str(p),relatorios+'/'+p.name])
            finally:
                spark.stop()


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--manifesto',required=True); p.add_argument('--relatorios',required=True)
    print(json.dumps(executar(**vars(p.parse_args())),ensure_ascii=False,indent=2))
