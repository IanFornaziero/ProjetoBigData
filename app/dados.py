"""Consultas agregadas com filtros aplicados no servidor; sem dependência de Streamlit."""
from datetime import datetime
from decimal import Decimal
import time


def nativo(x):
    if hasattr(x,'to_decimal'): return float(x.to_decimal())
    if isinstance(x,Decimal): return float(x)
    if isinstance(x,dict): return {k:nativo(v) for k,v in x.items() if k!='_id'}
    if isinstance(x,list): return [nativo(v) for v in x]
    return x


GRUPOS={'anual':['ano','produto','unidade_de_medida','estado_sigla'],
        'mensal':['competencia','produto','unidade_de_medida','estado_sigla'],
        'bandeira':['ano','produto','unidade_de_medida','estado_sigla','bandeira']}


def consulta_pg(conn,tipo,f):
    if f.get('historico'):
        from app.historico import pg
        return pg(conn,tipo,f)
    filtro='ano_origem BETWEEN %s AND %s AND estado_sigla=ANY(%s) AND produto=ANY(%s) AND unidade_de_medida=%s'
    params=[f['inicio'],f['fim'],list(f['ufs']),list(f['produtos']),f['unidade']]
    if tipo in GRUPOS:
        cols=','.join(GRUPOS[tipo]); where=' AND elegivel_preco'
        if tipo!='anual': where+=' AND estado_sigla=%s'; params.append(f['foco'])
        if tipo=='bandeira': where+=' AND ano=%s'; params.append(f['ano'])
        sql=f"SELECT {cols},count(*) observacoes,avg(preco_venda) preco_medio FROM dw.vw_precos WHERE {filtro}{where} GROUP BY {cols} HAVING count(*)>={int(f.get('minimo',1))}"
    elif tipo=='qualidade':
        sql=f'''SELECT ano_origem ano,count(*) total,
        sum(CASE WHEN NOT registro_invalido THEN 1 ELSE 0 END) validos,
        sum(CASE WHEN elegivel_preco THEN 1 ELSE 0 END) aptos FROM dw.vw_precos WHERE {filtro} GROUP BY ano_origem'''
    elif tipo=='compra':
        sql=f'''SELECT produto,unidade_de_medida,bandeira,count(*) observacoes,
        avg(preco_compra) compra_media,avg(preco_venda) venda_media,
        100*(avg(preco_venda)/nullif(avg(preco_compra),0)-1) acrescimo_pct
        FROM dw.vw_precos WHERE {filtro} AND estado_sigla=%s AND elegivel_preco AND preco_compra>0
        AND data_coleta BETWEEN DATE '2018-01-01' AND DATE '2020-08-31'
        GROUP BY produto,unidade_de_medida,bandeira HAVING count(*)>={int(f.get('minimo',1))}'''
        params.append(f['foco'])
    elif tipo=='box':
        sql=f'''SELECT estado_sigla,array_agg(preco_venda) precos FROM dw.vw_precos
        WHERE {filtro} AND elegivel_preco AND produto='GASOLINA' AND ano=%s
        GROUP BY estado_sigla HAVING count(*)>={int(f.get('minimo',1))}'''; params.append(f['ano'])
    else: raise ValueError('Consulta desconhecida')
    from psycopg.rows import dict_row
    with conn.cursor(row_factory=dict_row) as cur: return [nativo(r) for r in cur.execute(sql,params).fetchall()]


def consulta_mongo(db,tipo,f):
    if f.get('historico'):
        from app.historico import mongo
        return mongo(db,tipo,f)
    match={'ano_origem':{'$gte':f['inicio'],'$lte':f['fim']},'local.uf':{'$in':list(f['ufs'])},
           'combustivel.produto':{'$in':list(f['produtos'])},'combustivel.unidade':f['unidade']}
    campos={'ano':'$tempo.ano','produto':'$combustivel.produto','unidade_de_medida':'$combustivel.unidade',
            'estado_sigla':'$local.uf','bandeira':{'$ifNull':['$bandeira','BANDEIRA NÃO INFORMADA']},
            'competencia':{'$dateTrunc':{'date':'$data_coleta','unit':'month'}}}
    if tipo in GRUPOS:
        match['elegivel_preco']=True
        if tipo!='anual': match['local.uf']={'$in':[f['foco']] if f['foco'] in f['ufs'] else []}
        if tipo=='bandeira': match['tempo.ano']=f['ano']
        cols=GRUPOS[tipo]
        pipe=[{'$match':match},{'$group':{'_id':{c:campos[c] for c in cols},'observacoes':{'$sum':1},'preco_medio':{'$avg':'$preco_venda'}}},
              {'$match':{'observacoes':{'$gte':int(f.get('minimo',1))}}},{'$project':{'_id':0,**{c:'$_id.'+c for c in cols},'observacoes':1,'preco_medio':1}}]
    elif tipo=='qualidade':
        pipe=[{'$match':match},{'$group':{'_id':'$ano_origem','total':{'$sum':1},'validos':{'$sum':{'$cond':['$registro_invalido',0,1]}},'aptos':{'$sum':{'$cond':['$elegivel_preco',1,0]}}}},
              {'$project':{'_id':0,'ano':'$_id','total':1,'validos':1,'aptos':1}}]
    elif tipo=='compra':
        match.update({'elegivel_preco':True,'preco_compra':{'$gt':0},'data_coleta':{'$gte':datetime(2018,1,1),'$lt':datetime(2020,9,1)}})
        match['local.uf']={'$in':[f['foco']] if f['foco'] in f['ufs'] else []}
        cols=['produto','unidade_de_medida','bandeira']
        pipe=[{'$match':match},{'$group':{'_id':{c:campos[c] for c in cols},'observacoes':{'$sum':1},'compra_media':{'$avg':'$preco_compra'},'venda_media':{'$avg':'$preco_venda'}}},
              {'$match':{'observacoes':{'$gte':int(f.get('minimo',1))}}},{'$project':{'_id':0,**{c:'$_id.'+c for c in cols},'observacoes':1,'compra_media':1,'venda_media':1,'acrescimo_pct':{'$multiply':[100,{'$subtract':[{'$divide':['$venda_media','$compra_media']},1]}]}}}]
    elif tipo=='box':
        match.update({'elegivel_preco':True,'combustivel.produto':{'$in':['GASOLINA'] if 'GASOLINA' in f['produtos'] else []},'tempo.ano':f['ano']})
        pipe=[{'$match':match},{'$group':{'_id':'$local.uf','precos':{'$push':'$preco_venda'},'n':{'$sum':1}}},{'$match':{'n':{'$gte':int(f.get('minimo',1))}}},{'$project':{'_id':0,'estado_sigla':'$_id','precos':1}}]
    else: raise ValueError('Consulta desconhecida')
    return [nativo(r) for r in db.fatos.aggregate(pipe,maxTimeMS=20000)]
