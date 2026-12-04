"""Consultas sobre agregações da Gold completa, preservando contagens/somas."""
from app.dados import nativo,GRUPOS


def pg(conn,tipo,f):
    from psycopg.rows import dict_row
    if tipo not in ('anual','mensal','bandeira','qualidade','compra','box'): raise ValueError('Tipo inválido')
    where='ano BETWEEN %s AND %s AND estado_sigla=ANY(%s) AND unidade_de_medida=%s'
    params=[f['inicio'],f['fim'],list(f['ufs']),f['unidade']]
    if tipo!='box': where+=' AND produto=ANY(%s)'; params.append(list(f['produtos']))
    elif 'GASOLINA' not in f['produtos']: return []
    if tipo in ('mensal','bandeira','compra'): where+=' AND estado_sigla=%s'; params.append(f['foco'])
    if tipo in ('bandeira','box'): where+=' AND ano=%s'; params.append(f['ano'])
    minimo=int(f.get('minimo',1))
    if tipo in GRUPOS:
        sql=f"SELECT {','.join(GRUPOS[tipo])},observacoes,preco_medio FROM dw.painel_{tipo} WHERE {where} AND observacoes>={minimo}"
    elif tipo=='qualidade':
        sql=f'SELECT ano,sum(total) total,sum(validos) validos,sum(aptos) aptos FROM dw.painel_qualidade WHERE {where} GROUP BY ano'
    elif tipo=='compra':
        sql=f'''SELECT produto,unidade_de_medida,bandeira,sum(observacoes) observacoes,
        sum(soma_compra)/sum(observacoes) compra_media,sum(soma_venda)/sum(observacoes) venda_media,
        100*(sum(soma_venda)/nullif(sum(soma_compra),0)-1) acrescimo_pct
        FROM dw.painel_compra WHERE {where} GROUP BY produto,unidade_de_medida,bandeira HAVING sum(observacoes)>={minimo}'''
    else:
        sql=f'''SELECT estado_sigla,observacoes,q1,mediana,q3,limite_inferior,limite_superior FROM dw.painel_box WHERE {where} AND observacoes>={minimo}'''
    with conn.cursor(row_factory=dict_row) as cur: return [nativo(x) for x in cur.execute(sql,params).fetchall()]


def mongo(db,tipo,f):
    if tipo not in ('anual','mensal','bandeira','qualidade','compra','box'): raise ValueError('Tipo inválido')
    match={'ano':{'$gte':f['inicio'],'$lte':f['fim']},'estado_sigla':{'$in':list(f['ufs'])},'unidade_de_medida':f['unidade']}
    if tipo!='box': match['produto']={'$in':list(f['produtos'])}
    elif 'GASOLINA' not in f['produtos']: return []
    if tipo in ('mensal','bandeira','compra'): match['estado_sigla']={'$in':[f['foco']] if f['foco'] in f['ufs'] else []}
    if tipo in ('bandeira','box'): match['ano']=f['ano']
    minimo=int(f.get('minimo',1)); pipe=[{'$match':match}]
    if tipo in GRUPOS:
        pipe += [{'$match':{'observacoes':{'$gte':minimo}}},{'$project':{'_id':0,**{c:1 for c in GRUPOS[tipo]},'observacoes':1,'preco_medio':1}}]
    elif tipo=='qualidade':
        pipe += [{'$group':{'_id':'$ano','total':{'$sum':'$total'},'validos':{'$sum':'$validos'},'aptos':{'$sum':'$aptos'}}},{'$project':{'_id':0,'ano':'$_id','total':1,'validos':1,'aptos':1}}]
    elif tipo=='compra':
        cols=['produto','unidade_de_medida','bandeira']
        pipe += [{'$group':{'_id':{c:'$'+c for c in cols},'observacoes':{'$sum':'$observacoes'},'compra':{'$sum':'$soma_compra'},'venda':{'$sum':'$soma_venda'}}},
            {'$match':{'observacoes':{'$gte':minimo}}},{'$project':{'_id':0,**{c:'$_id.'+c for c in cols},'observacoes':1,'compra_media':{'$divide':['$compra','$observacoes']},'venda_media':{'$divide':['$venda','$observacoes']},'acrescimo_pct':{'$multiply':[100,{'$subtract':[{'$divide':['$venda','$compra']},1]}]}}}]
    else: pipe += [{'$match':{'observacoes':{'$gte':minimo}}},{'$project':{'_id':0,'estado_sigla':1,'observacoes':1,'q1':1,'mediana':1,'q3':1,'limite_inferior':1,'limite_superior':1}}]
    return [nativo(x) for x in db['painel_'+tipo].aggregate(pipe,maxTimeMS=20000)]
