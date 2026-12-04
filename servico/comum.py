import json
import math
from datetime import date,datetime
from decimal import Decimal
from pathlib import Path


def linhas(pasta):
    import pyarrow.parquet as pq
    for p in sorted(Path(pasta).rglob('*.parquet')):
        for b in pq.ParquetFile(p).iter_batches(batch_size=1000):
            yield from b.to_pylist()


def bson_valor(x):
    from bson.decimal128 import Decimal128
    if isinstance(x,Decimal): return Decimal128(x)
    if isinstance(x,date) and not isinstance(x,datetime): return datetime.combine(x,datetime.min.time())
    if isinstance(x,dict): return {k:bson_valor(v) for k,v in x.items()}
    if isinstance(x,list): return [bson_valor(v) for v in x]
    return x


def normal(x):
    if hasattr(x,'to_decimal'): return x.to_decimal()
    if isinstance(x,datetime): return x.date().isoformat() if x.time()==datetime.min.time() else x.isoformat()
    if isinstance(x,date): return x.isoformat()
    return x


def validar(esperado,obtido):
    """Multiconjuntos, ordenados por atributos não numéricos e depois números; tolerância decimal."""
    if len(esperado)!=len(obtido): raise ValueError('Contagem do resultado diverge da referência Spark')
    if not esperado: return
    cols=sorted(esperado[0])
    identidade=[c for c in ('ano','produto','unidade_de_medida','estado_sigla','bandeira','competencia') if c in cols]
    def chave(r):
        return tuple(str(normal(r.get(c))) for c in identidade)
    for a,b in zip(sorted(esperado,key=chave),sorted(obtido,key=chave)):
        for c in cols:
            x,y=normal(a.get(c)),normal(b.get(c))
            if x is None or y is None:
                if x!=y: raise ValueError('Nulos divergentes em '+c)
            elif isinstance(x,(int,float,Decimal)) or isinstance(y,(int,float,Decimal)):
                if not math.isclose(float(x),float(y),rel_tol=1e-7,abs_tol=1e-7): raise ValueError('Medida divergente: '+c)
            elif x!=y: raise ValueError('Atributo divergente: '+c)


def salvar(p,x):
    Path(p).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str),encoding='utf-8')


def referencias(pacote):
    dados=json.loads((pacote/'esperados.json').read_text(encoding='utf-8'))
    schemas=json.loads((pacote/'schemas_esperados.json').read_text(encoding='utf-8'))
    for i,rows in dados.items():
        for row in rows:
            for f in schemas[i]['fields']:
                c,t=f['name'],f['type']; v=row.get(c)
                if v is None: continue
                if t.startswith('decimal'): row[c]=Decimal(str(v))
                elif t=='date': row[c]=date.fromisoformat(v)
    return dados


def registrar_resultado(raiz,rel,r,experimento=None):
    import csv
    alvo=Path(raiz)/'benchmarks/resultados.csv'
    if not alvo.exists(): raise ValueError('Arquivo central de benchmarks não encontrado')
    with alvo.open(encoding='utf-8',newline='') as f:
        reader=csv.DictReader(f); campos=reader.fieldnames
        if any(x['execucao']==rel.name for x in reader): return
    verificacao=r.get('acao')=='verificar_conexoes' or (r.get('fase')=='conexoes' and r.get('status')=='concluido' and not r.get('recorte'))
    dados={'execucao':rel.name,'experimento':experimento or ('etapa4_conexoes' if verificacao else 'etapa4_publicacao'),'tecnologia':'postgres_mongo_cliente',
        'formato':'postgres_documento','fracao_dados':'mesmo pacote; ver resumo','executores':1,'repeticao':1,
        'tempo_s':r['segundos'],'status':r['status'],'cpu_media_pct':r.get('cpu_pct_medio'),
        'cpu_max_pct':r.get('cpu_pct_maximo'),'ram_media_bytes':r.get('ram_bytes_medio'),
        'ram_max_bytes':r.get('ram_bytes_maximo'),'relatorio':str(rel)}
    with alvo.open('a',encoding='utf-8',newline='') as f:
        csv.DictWriter(f,fieldnames=campos).writerow({k:dados.get(k) for k in campos})
