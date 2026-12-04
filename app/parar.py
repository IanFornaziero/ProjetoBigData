"""Encerra as sessões do painel por sinalizador; preserva logs e métricas."""
from pathlib import Path
import json
root=Path(__file__).resolve().parents[1]
n=0
for p in (root/'reports/parte2/painel').glob('*/resumo.json'):
    r=json.loads(p.read_text(encoding='utf-8'))
    if r.get('status')=='executando':
        (p.parent/'PARAR').touch(); n+=1
print('Sinal de encerramento enviado a',n,'sessão(ões). Aguarde alguns segundos.')
