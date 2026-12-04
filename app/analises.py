import pandas as pd


def nacional(anual,inicio,fim):
    cols=['produto','unidade_de_medida']
    if anual.empty: return pd.DataFrame()
    n=anual.groupby(cols+['estado_sigla']).ano.nunique()
    painel=n[n==fim-inicio+1].reset_index()[cols+['estado_sigla']]
    a=anual.merge(painel,on=cols+['estado_sigla']).groupby(['ano']+cols,as_index=False).agg(preco_medio=('preco_medio','mean'),ufs=('estado_sigla','nunique'))
    base=a[a.ano==inicio][cols+['preco_medio']].rename(columns={'preco_medio':'preco_base'})
    a=a.merge(base,on=cols); a['aumento_pct']=100*(a.preco_medio/a.preco_base-1)
    if a.empty: return a
    a=variacoes(a,cols,'ano')
    return a


def variacoes(a,chaves,tempo):
    a=a.sort_values(chaves+[tempo]).copy()
    prev=a.groupby(chaves)[tempo].shift(1); preco=a.groupby(chaves).preco_medio.shift(1)
    if tempo=='ano': consecutivo=a[tempo]==prev+1
    else: consecutivo=pd.to_datetime(a[tempo])==pd.to_datetime(prev)+pd.DateOffset(months=1)
    a['variacao_pct']=(100*(a.preco_medio/preco-1)).where(consecutivo)
    return a


def etanol(anual,inicio,fim):
    if anual.empty: return pd.DataFrame()
    e=anual[anual.produto=='ETANOL']; g=anual[anual.produto=='GASOLINA']
    p=e.merge(g,on=['ano','estado_sigla','unidade_de_medida'],suffixes=('_e','_g'))
    if p.empty: return p
    uf=p.groupby('estado_sigla').ano.nunique(); p=p[p.estado_sigla.isin(uf[uf==fim-inicio+1].index)]
    p=p.groupby('ano',as_index=False).agg(etanol=('preco_medio_e','mean'),gasolina=('preco_medio_g','mean'))
    p['diferenca_pct']=100*(p.gasolina-p.etanol)/p.gasolina
    return p
