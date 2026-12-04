"""Configuração homogênea do laboratório HDFS/YARN e processo principal."""
import os
import subprocess
import sys
from pathlib import Path
from xml.etree.ElementTree import Element,SubElement,ElementTree


def xml(nome,propriedades):
    raiz=Element('configuration')
    for nome_prop,valor in propriedades.items():
        p=SubElement(raiz,'property'); SubElement(p,'name').text=nome_prop; SubElement(p,'value').text=str(valor)
    ElementTree(raiz).write(Path(os.environ['HADOOP_CONF_DIR'])/nome,encoding='UTF-8',xml_declaration=True)


xml('core-site.xml',{'fs.defaultFS':'hdfs://namenode:9000'})
xml('hdfs-site.xml',{'dfs.replication':2,'dfs.blocksize':134217728,
    'dfs.namenode.name.dir':'file:///hadoop/name','dfs.datanode.data.dir':'file:///hadoop/data',
    'dfs.namenode.rpc-address':'namenode:9000','dfs.namenode.http-address':'0.0.0.0:9870'})
xml('yarn-site.xml',{'yarn.resourcemanager.hostname':'resourcemanager',
    'yarn.nodemanager.resource.memory-mb':int(os.environ.get('YARN_MEMORY_MB','2048')),
    'yarn.nodemanager.resource.cpu-vcores':int(os.environ.get('YARN_VCORES','2')),
    'yarn.scheduler.minimum-allocation-mb':256,
    'yarn.scheduler.maximum-allocation-mb':int(os.environ.get('YARN_MEMORY_MB','2048')),
    'yarn.nodemanager.vmem-check-enabled':'false','yarn.nodemanager.pmem-check-enabled':'false',
    'yarn.nodemanager.aux-services':'mapreduce_shuffle',
    'yarn.nodemanager.env-whitelist':'JAVA_HOME,HADOOP_HOME,HADOOP_CONF_DIR,PATH,LANG,PYSPARK_PYTHON'})
xml('mapred-site.xml',{'mapreduce.framework.name':'yarn'})
papel=sys.argv[1]
if papel=='namenode':
    if not Path('/hadoop/name/current/VERSION').exists():
        subprocess.run(['hdfs','namenode','-format','-nonInteractive'],check=True)
    args=['hdfs','namenode']
elif papel=='resourcemanager':
    args=['yarn','resourcemanager']
elif papel=='worker':
    subprocess.run(['hdfs','--daemon','start','datanode'],check=True)
    args=['yarn','nodemanager']
elif papel=='client':
    args=['sleep','infinity']
else:
    raise ValueError('Papel desconhecido: '+papel)
os.execvp(args[0],args)
