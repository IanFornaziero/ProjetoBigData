"""Copia apenas métricas de avaliação, sem dados ANP, logs, URIs ou estado local."""
import json
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
DESTINO=ROOT/'benchmarks/evidencias'
SEGUROS={'status','fase','acao','inicio_utc','segundos','codigo_saida','limite_s','metodo',
         'cpu_media_pct','cpu_max_pct','ram_media_bytes','ram_max_bytes','cpu_pct_medio','cpu_pct_maximo',
         'ram_bytes_medio','ram_bytes_maximo','amostras','cobertura_monitor','tarefas_tentativas',
         'estagios_com_tarefas','shuffle_read_bytes','shuffle_write_bytes','executor_run_time_ms',
         'eventos_disponiveis','intervalo_s','classe_erro','anos_na_silver','anos_solicitados_ausentes',
         'linhas_fato','linhas_silver','bytes_gold','bytes_silver'}


def preparar():
    n=0
    arquivos=set((ROOT/'reports/parte2').glob('*/*/amostras.jsonl'))
    for fase in ('servico','benchmark_painel'):
        arquivos.update((ROOT/'reports/parte2'/fase).glob('*/resumo.json'))
    for origem in sorted({p.parent for p in arquivos}):
        destino=DESTINO/origem.relative_to(ROOT/'reports/parte2'); destino.mkdir(parents=True,exist_ok=True)
        for nome in ('resumo.json','desempenho.json'):
            p=origem/nome
            if not p.exists(): continue
            dados=json.loads(p.read_text(encoding='utf-8')); limpo={k:v for k,v in dados.items() if k in SEGUROS}
            limpo['copia_historica']=True
            if origem.parent.name=='servico':
                for banco in ('postgres','mongo'):
                    if banco in dados:
                        limpo[banco]={k:v for k,v in dados[banco].items() if k in {'consultas','database_bytes','dw_bytes','data_bytes','storage_bytes','index_bytes'}}
                for k in ('postgres_carga_s','mongo_carga_s'):
                    if k in dados: limpo[k]=dados[k]
            if origem.parent.name=='benchmark_painel' and 'grupos' in dados: limpo['grupos']=dados['grupos']
            (destino/nome).write_text(json.dumps(limpo,ensure_ascii=False,indent=2),encoding='utf-8'); n+=1
        p=origem/'amostras.jsonl'
        if p.exists():
            linhas=[]
            for linha in p.read_text(encoding='utf-8').splitlines():
                try: d=json.loads(linha)
                except json.JSONDecodeError: continue
                if all(k in d for k in ('tempo_s','cpu_pct','ram_bytes')):
                    linhas.append(json.dumps({k:d[k] for k in ('tempo_s','cpu_pct','ram_bytes')},separators=(',',':')))
            (destino/'amostras.jsonl').write_text('\n'.join(linhas)+'\n',encoding='utf-8'); n+=1
    pacote=ROOT/'data/servico/20261203T134706243100Z'
    if pacote.exists():
        tamanho=sum(p.stat().st_size for p in pacote.rglob('*.parquet') if 'documentos' not in p.relative_to(pacote).parts)
        (DESTINO/'armazenamento.json').write_text(json.dumps({'parquet_dimensional_bytes':tamanho,'escopo':'amostra etapa 4; sem cópia documental'},indent=2),encoding='utf-8')
    print('Arquivos de métricas preparados:',n)


if __name__=='__main__': preparar()
