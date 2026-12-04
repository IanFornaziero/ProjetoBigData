"""Teste integrado pequeno: rodar por spark-submit, fora do discover unittest."""
import csv
import json
import subprocess
import sys
import zipfile
import hashlib
from pathlib import Path

sys.path.insert(0,'/workspace')
from spark.silver import main

rel=Path(sys.argv[1]); rel.mkdir(parents=True,exist_ok=True)
latin1='--latin1' in sys.argv
encoding='latin-1' if latin1 else 'utf-8'
cab=['Regiao - Sigla','Estado - Sigla','Municipio','Revenda','CNPJ da Revenda','Cep','Produto','Data da Coleta','Valor de Venda','Valor de Compra','Unidade de Medida','Bandeira']
csvpath=rel/'amostra.csv'
rows=[['SE','SP','SAO PAULO','Posto '+str(i),'00123456000100','01001000','GASOLINA','01/01/2025',str(5+i/100).replace('.',','),'','R$ / litro','BRANCA'] for i in range(32)]
rows+=[rows[0],['SE','SP','SAO PAULO','Extremo','00123456000100','01001000','GASOLINA','31/02/2025','-2,00','','R$ / litro','BRANCA']]
rows+=[['SE','SP','SAO PAULO','Outlier','00123456000100','01001000','GASOLINA','01/01/2025','50,00','','R$ / litro','BRANCA']]
if latin1:
    for row in rows:
        row[2]='SÃO PAULO'
with csvpath.open('w',encoding=encoding,newline='') as f:
    w=csv.writer(f,delimiter=';'); w.writerow(cab); w.writerows(rows); w.writerow([' ']*len(cab))
dest='/datalake/testes/anp_silver_input/'+rel.name
subprocess.run(['hdfs','dfs','-mkdir','-p',dest],check=True)
zipado='--zip' in sys.argv
original=csvpath
meta={'colunas':cab,'encoding':encoding,'linhas':len(rows)}
csvs=[meta]
if zipado:
    original=rel/'amostra.zip'
    membro='Preços semestrais - AUTOMOTIVOS_2025.01.csv'
    vazio=b';'.join(c.encode(encoding) for c in cab)+b'\n'
    with zipfile.ZipFile(original,'w',compression=zipfile.ZIP_DEFLATED) as z:
        z.write(csvpath,membro)
        z.writestr('segundo.csv',vazio)
    meta.update(membro=membro,csv_sha256=hashlib.sha256(csvpath.read_bytes()).hexdigest())
    csvs.append({'colunas':cab,'encoding':encoding,'linhas':0,'membro':'segundo.csv','csv_sha256':hashlib.sha256(vazio).hexdigest()})
subprocess.run(['hdfs','dfs','-put',str(original),dest+'/'+original.name],check=True)
manifesto=[{'recurso_id':'teste-2025-01','ano':2025,'semestre':1,'status':'concluido','hdfs_arquivo':dest+'/'+original.name,'csvs':csvs,'download':{'sha256':hashlib.sha256(original.read_bytes()).hexdigest()}}]
m=rel/'manifesto.json'; m.write_text(json.dumps(manifesto),encoding='utf-8')
sys.argv=['silver.py','--manifesto',str(m),'--relatorios',str(rel),'--anos','2025','--repeticoes','1','--destino-base','/datalake/testes/anp_silver_output']
main()
v=json.loads((rel/'validacao.json').read_text(encoding='utf-8'))[0]
assert v['linhas']==35,v
assert v['qualidade']['duplicado_excedente']==1,v
assert v['qualidade']['data_invalida']==1,v
assert v['qualidade']['preco_venda_invalido']==1,v
assert v['qualidade']['outlier_preco_iqr']==1,v
schema=json.loads((rel/'schema.json').read_text(encoding='utf-8'))
tipos={c['name']:c['type'] for c in schema['fields']}
assert tipos['cnpj_revenda']==tipos['cep']=='string',tipos
assert tipos['valor_de_venda']=='decimal(18,4)',tipos
if latin1:
    codificacoes=json.loads((rel/'codificacoes.json').read_text(encoding='utf-8'))
    assert all(c['spark']=='ISO-8859-1' for c in codificacoes),codificacoes
    # Conferir texto após a escrita, sem inferir partições Hive pelo Arrow.
    resumo=json.loads((rel/'resumo.json').read_text(encoding='utf-8'))
    download=rel/'parquet_validacao'
    subprocess.run(['hdfs','dfs','-get',resumo['saida'],str(download)],check=True)
    import pyarrow.parquet as pq
    municipios=set()
    for f in download.rglob('*.parquet'):
        municipios.update(pq.ParquetFile(f).read(columns=['municipio']).column(0).to_pylist())
    assert municipios=={'SÃO PAULO'},municipios
if zipado:
    fontes=json.loads((rel/'fontes_leitura.json').read_text(encoding='utf-8'))
    assert len(fontes)==2,fontes
    assert all(r['hdfs_original'].endswith('.zip') for r in fontes),fontes
    assert all(r['hdfs_arquivo'].startswith('/datalake/temporario/') for r in fontes),fontes
    tempos=json.loads((rel/'tempos_leitura.json').read_text(encoding='utf-8'))
    assert all(r['linhas']==35 for r in tempos),tempos
print('SMOKE_SILVER_OK',flush=True)
