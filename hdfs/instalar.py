"""Baixa distribuições oficiais fixadas e verifica SHA-512 antes da extração."""
import hashlib
import re
import subprocess
import sys
from pathlib import Path
from urllib.request import urlopen

produto,versao=sys.argv[1:]
nome=f'hadoop-{versao}.tar.gz' if produto=='hadoop' else f'spark-{versao}-bin-hadoop3.tgz'
base=f'https://archive.apache.org/dist/hadoop/common/hadoop-{versao}' if produto=='hadoop' else f'https://archive.apache.org/dist/spark/spark-{versao}'
arquivo=Path('/tmp')/nome
with urlopen(base+'/'+nome,timeout=120) as entrada, arquivo.open('wb') as saida:
    while bloco:=entrada.read(1024*1024):
        saida.write(bloco)
with urlopen(base+'/'+nome+'.sha512',timeout=60) as entrada:
    checksum=entrada.read().decode()
esperados=re.findall(r'\b[0-9a-fA-F]{128}\b',checksum)
digest=hashlib.sha512()
with arquivo.open('rb') as entrada:
    while bloco:=entrada.read(1024*1024):
        digest.update(bloco)
if digest.hexdigest().lower() not in [x.lower() for x in esperados]:
    raise ValueError('SHA-512 não confere: '+nome)
destino=Path('/opt')/produto; destino.mkdir()
subprocess.run(['tar','-xzf',str(arquivo),'-C',str(destino),'--strip-components=1'],check=True)
arquivo.unlink()
