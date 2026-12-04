import copy
import plotly.graph_objects as go
import plotly.express as px

UF_COD=dict(zip('RO AC AM RR PA AP TO MA PI CE RN PB PE AL SE BA MG ES RJ SP PR SC RS MS MT GO DF'.split(),[str(x) for x in (11,12,13,14,15,16,17,21,22,23,24,25,26,27,28,29,31,32,33,35,41,42,43,50,51,52,53)]))


def orientar_d3(geo):
    geo=copy.deepcopy(geo)
    for f in geo['features']:
        g=f['geometry']; poligonos=[g['coordinates']] if g['type']=='Polygon' else g['coordinates']
        for p in poligonos:
            for i,ring in enumerate(p):
                area=sum(a[0]*b[1]-b[0]*a[1] for a,b in zip(ring,ring[1:]))/2
                # D3: exterior horário; buracos anti-horários (oposto ao RFC 7946).
                if (i==0 and area>0) or (i>0 and area<0): ring.reverse()
    return geo


def mapa(df,geo,valor,label):
    geo=orientar_d3(geo); d=df.copy(); d['codigo']=d.estado_sigla.map(UF_COD)
    fig=go.Figure(go.Choropleth(geojson=geo,featureidkey='properties.codarea',locations=list(UF_COD.values()),
        z=[0]*27,colorscale=[[0,'#d1d5db'],[1,'#d1d5db']],showscale=False,hoverinfo='skip',marker_line_color='white',marker_line_width=0.6))
    kwargs={}
    if valor=='variacao_pct': kwargs=dict(color_continuous_scale='RdYlGn_r',color_continuous_midpoint=0)
    else: kwargs=dict(color_continuous_scale='YlOrRd')
    trace=px.choropleth(d,geojson=geo,featureidkey='properties.codarea',locations='codigo',color=valor,
        hover_name='estado_sigla',hover_data=['observacoes'] if 'observacoes' in d else None,labels={valor:label},**kwargs)
    fig.add_trace(trace.data[0]); fig.update_layout(coloraxis=trace.layout.coloraxis)
    fig.update_geos(visible=False,projection_type='mercator',lonaxis_range=[-75,-32],lataxis_range=[-35,6])
    return fig
