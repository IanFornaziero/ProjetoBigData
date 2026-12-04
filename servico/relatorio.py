"""Atualiza a comparação 4.3 com medidas reais de uma tentativa de publicação."""
import argparse,json
from pathlib import Path
root=Path(__file__).resolve().parents[1]
p=argparse.ArgumentParser(); p.add_argument('--resumo',type=Path,required=True); a=p.parse_args()
r=json.loads(a.resumo.read_text(encoding='utf-8')); doc=root/'docs/comparacao_modelos_etapa4.md'
t=doc.read_text(encoding='utf-8').split('\n## Medições da publicação registrada')[0]
pg=r.get('postgres',{}); mg=r.get('mongo',{})
def mb(n): return (f'{float(n)/1_000_000:.2f}'.replace('.',',')+' MB') if n is not None else 'não concluído'
def segundos(n): return f'{float(n):.2f}'.replace('.',',')+' s' if n is not None else 'não concluído'
t+='\n## Medições da publicação registrada\n\n'
t+=f"Fonte: `{a.resumo.as_posix()}`. Status global: **{r['status']}**. Os tempos abaixo não são um benchmark controlado de consultas.\n\n"
t+='| Medida | Supabase/PostgreSQL | MongoDB Atlas |\n| --- | --- | --- |\n'
t+=f"| Tempo da fase (carga/índices/validação) | {segundos(r.get('postgres_carga_s'))} | {segundos(r.get('mongo_carga_s'))} |\n"
t+=f"| Tamanho | dw: {mb(pg.get('dw_bytes'))}; banco: {mb(pg.get('database_bytes'))} | dados: {mb(mg.get('data_bytes'))}; armazenamento: {mb(mg.get('storage_bytes'))}; índices: {mb(mg.get('index_bytes'))} |\n"
t+=f"| Consultas verificadas | {len(pg.get('consultas',{}))} SQL | {len([x for x in mg.get('consultas',{}).values() if x.get('tipo')=='pipeline_nativo'])} nativas e quatro materializadas Spark |\n"
if r.get('recorte'):
    m=r['recorte']; n=f"{m['contagens']['fato_preco_combustivel']:,}".replace(',','.')
    t+=f"\nRecorte: {m['inicio']}–{m['fim']}, módulo {m['modulo']}, **{n} fatos**; seis dimensões completas.\n"
    pacote=root/'data/servico'/Path(m['hdfs']).name.split('execucao=')[-1]
    if pacote.exists():
        tamanho=sum(p.stat().st_size for p in pacote.rglob('*.parquet') if 'documentos' not in p.relative_to(pacote).parts)
        t+=f"\nModelo dimensional do recorte em Parquet: **{mb(tamanho)}** (dimensões/fato/agregados, exclui cópia documental auxiliar; cópia exportada com compressão padrão Spark). Não é o tamanho da Gold completa nem inclui réplicas HDFS.\n"
if mg: t+=f"\nBanco Atlas: `{mg['banco']}`. Use esse nome ao configurar o usuário readOnly.\n"
doc.write_text(t,encoding='utf-8')
print(doc)
