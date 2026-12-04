"""Seis consultas nativas equivalentes ao SQL, sobre o mesmo recorte."""
def pipeline(numero,inicio=2018,fim=2025,destaque=2025,uf='SP',minimo=30):
    if numero==3:
        return 'agg_precos_uf_ano',[
            {'$match':{'ano':destaque}},
            {'$setWindowFields':{'partitionBy':{'produto':'$produto','unidade':'$unidade_de_medida'},'sortBy':{'preco_medio':1},'output':{'ranking_preco':{'$denseRank':{}}}}},
            {'$project':{'_id':0}}]
    if numero==4:
        return 'agg_precos_uf_ano',[
            {'$match':{'ano':{'$gte':inicio,'$lte':fim}}},
            {'$setWindowFields':{'partitionBy':{'produto':'$produto','unidade':'$unidade_de_medida','uf':'$estado_sigla'},'sortBy':{'ano':1},'output':{'ano_anterior':{'$shift':{'output':'$ano','by':-1}},'preco_anterior':{'$shift':{'output':'$preco_medio','by':-1}}}}},
            {'$set':{'variacao_anual_pct':{'$cond':[{'$eq':['$ano',{'$add':['$ano_anterior',1]}]},{'$multiply':[100,{'$subtract':[{'$divide':['$preco_medio','$preco_anterior']},1]}]},None]}}},
            {'$project':{'_id':0}}]
    if numero==5:
        return 'agg_precos_bandeira',[{'$match':{'ano':destaque,'estado_sigla':uf,'produto':{'$in':['GASOLINA','ETANOL']}}},{'$project':{'_id':0}}]
    if numero==6:
        from datetime import datetime
        return 'fatos',[
            {'$match':{'elegivel_preco':True,'local.uf':uf,'preco_compra':{'$gt':0},'data_coleta':{'$gte':datetime(2018,1,1),'$lt':datetime(2020,9,1)}}},
            {'$group':{'_id':{'produto':'$combustivel.produto','unidade':'$combustivel.unidade','bandeira':{'$ifNull':['$bandeira','BANDEIRA NÃO INFORMADA']}},'pares_validos':{'$sum':1},'compra_media':{'$avg':'$preco_compra'},'venda_media':{'$avg':'$preco_venda'}}},
            {'$match':{'pares_validos':{'$gte':minimo}}},
            {'$project':{'_id':0,'produto':'$_id.produto','unidade_de_medida':'$_id.unidade','bandeira':'$_id.bandeira','pares_validos':1,'compra_media':1,'venda_media':1,'acrescimo_sobre_compra_pct':{'$multiply':[100,{'$subtract':[{'$divide':['$venda_media','$compra_media']},1]}]}}}]
    if numero==7:
        return 'fatos',[
            {'$match':{'ano_origem':{'$gte':inicio,'$lte':fim}}},
            {'$group':{'_id':'$ano_origem','registros':{'$sum':1}}},
            {'$project':{'_id':0,'ano':'$_id','registros':1}},
            {'$setWindowFields':{'sortBy':{'ano':1},'output':{'ano_anterior':{'$shift':{'output':'$ano','by':-1}},'registros_anteriores':{'$shift':{'output':'$registros','by':-1}}}}},
            {'$set':{'crescimento_registros_pct':{'$cond':[{'$eq':['$ano',{'$add':['$ano_anterior',1]}]},{'$multiply':[100,{'$subtract':[{'$divide':['$registros','$registros_anteriores']},1]}]},None]}}}]
    if numero==10:
        return 'fatos',[
            {'$match':{'ano_origem':{'$gte':inicio,'$lte':fim}}},
            {'$group':{'_id':'$ano_origem','total_bronze':{'$sum':1},'validos_apos_tratamento':{'$sum':{'$cond':['$registro_invalido',0,1]}},'aptos_analise':{'$sum':{'$cond':['$elegivel_preco',1,0]}}}},
            {'$project':{'_id':0,'ano':'$_id','total_bronze':1,'validos_apos_tratamento':1,'aptos_analise':1,'aptos_pct':{'$multiply':[100,{'$divide':['$aptos_analise','$total_bronze']}]}}}]
    raise ValueError('Consultas nativas: 3,4,5,6,7,10; demais resultados são materializados pelo Spark.')
