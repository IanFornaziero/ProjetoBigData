"""Inicia Streamlit local/ngrok e registra sessão, URL e métricas sem segredos."""
import argparse,json,os,socket,subprocess,sys,time,threading,re
from datetime import datetime,timezone
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]


def token_ngrok(valor):
    partes=valor.strip().split()
    if len(partes)==4 and partes[:3]==['ngrok','config','add-authtoken']:
        return partes[3].strip(chr(34)+chr(39))
    return valor.strip()


def main():
    p=argparse.ArgumentParser(); p.add_argument('--ngrok',action='store_true'); p.add_argument('--porta',type=int,default=8501); a=p.parse_args()
    from dotenv import dotenv_values
    import toml
    env=dotenv_values(ROOT/'.env')
    pg=env.get('SUPABASE_READONLY_DB_URL'); mg=env.get('MONGODB_READONLY_URI')
    if not pg or not mg: sys.exit('Preencha as duas conexões de leitura no .env.')
    with socket.socket() as s:
        if s.connect_ex(('127.0.0.1',a.porta))==0: sys.exit('Porta já ocupada; confira o painel em execução ou use --porta.')
    pasta=ROOT/'.streamlit'; pasta.mkdir(exist_ok=True)
    segredo=pasta/'secrets.toml'
    atual=toml.loads(segredo.read_text(encoding='utf-8')) if segredo.exists() else {}
    atual.update(SUPABASE_READONLY_DB_URL=pg,MONGODB_READONLY_URI=mg,
                 MONGODB_DATABASE=env.get('MONGODB_PANEL_DATABASE','dw_anp_20261203t135337662088z'))
    if env.get('PAINEL_HISTORICO_COMPLETO'):
        atual['HISTORICO_COMPLETO']=env['PAINEL_HISTORICO_COMPLETO'].lower() in ('true','1','sim')
    segredo.write_text(toml.dumps(atual),encoding='utf-8')
    rel=ROOT/'reports/parte2/painel'/datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ'); rel.mkdir(parents=True)
    r={'status':'iniciando','url_local':f'http://localhost:{a.porta}','metodo':'CPU/RSS do processo Streamlit local; não mede servidores remotos'}
    def salvar(): (rel/'resumo.json').write_text(json.dumps(r,ensure_ascii=False,indent=2),encoding='utf-8')
    salvar(); proc=None; listener=None; inicio=time.perf_counter(); amostras=[]
    try:
        with (rel/'streamlit.log').open('w',encoding='utf-8') as log:
            proc=subprocess.Popen([sys.executable,'-m','streamlit','run','app/streamlit_app.py',
                '--server.address','127.0.0.1','--server.port',str(a.porta),'--server.headless','true','--browser.gatherUsageStats','false'],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
            r['pid_streamlit']=proc.pid
            import urllib.request
            for _ in range(60):
                if proc.poll() is not None: raise RuntimeError('Streamlit encerrou ao iniciar')
                try:
                    with urllib.request.urlopen(f'http://127.0.0.1:{a.porta}/_stcore/health',timeout=2) as resp:
                        if resp.status==200: break
                except Exception: time.sleep(0.5)
            else: raise TimeoutError('Health check não respondeu')
            if a.ngrok:
                token=token_ngrok(env.get('NGROK_AUTHTOKEN') or env.get('ngrok_authtoken') or '')
                if not token: raise ValueError('Token ngrok ausente')
                import ngrok
                listener=ngrok.forward(f'127.0.0.1:{a.porta}',authtoken=token)
                r['url_publica']=listener.url()
            r.update(status='executando',pid_controlador=os.getpid()); salvar()
            print('Painel:',r.get('url_publica',r['url_local']),flush=True)
            print('Relatórios:',rel,flush=True)
            import psutil
            ps=psutil.Process(proc.pid); ps.cpu_percent()
            with (rel/'amostras.jsonl').open('w',encoding='utf-8',buffering=1) as f:
                while proc.poll() is None:
                    # Arquivo sinalizador permite encerramento auditável do processo em segundo plano.
                    if (rel/'PARAR').exists(): break
                    row={'tempo_s':time.perf_counter()-inicio,'cpu_pct':ps.cpu_percent(),'ram_bytes':ps.memory_info().rss}
                    amostras.append(row); f.write(json.dumps(row)+'\n'); time.sleep(2)
            r['status']='encerrado' if proc.poll() in (None,0) else 'falha'
    except KeyboardInterrupt: r['status']='encerrado_pelo_usuario'
    except Exception as e:
        msg=str(e)
        for valor in env.values():
            if valor and len(valor)>8: msg=msg.replace(valor,'[redigido]')
        if env.get('NGROK_AUTHTOKEN'): msg=msg.replace(token_ngrok(env['NGROK_AUTHTOKEN']),'[redigido]')
        msg=re.sub(r'[A-Za-z0-9+/=_-]{20,}','[redigido]',msg)
        r.update(status='falha',classe_erro=type(e).__name__,erro=msg)
    finally:
        if listener:
            import ngrok
            try: ngrok.disconnect(listener.url())
            except Exception as e: r['aviso_encerramento_tunel']=type(e).__name__
        if proc and proc.poll() is None:
            proc.terminate()
            try: proc.wait(timeout=10)
            except subprocess.TimeoutExpired: proc.kill(); proc.wait()
        r['segundos']=time.perf_counter()-inicio
        for c in ('cpu_pct','ram_bytes'):
            r[c+'_medio']=sum(x[c] for x in amostras)/len(amostras) if amostras else None
            r[c+'_maximo']=max((x[c] for x in amostras),default=None)
        salvar()
    if r['status']=='falha': sys.exit(1)


if __name__=='__main__': main()
