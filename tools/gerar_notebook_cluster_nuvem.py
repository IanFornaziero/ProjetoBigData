"""Controle do cluster pela interface Colab; nunca provisiona ao gerar este arquivo."""
import json
from pathlib import Path
from gerar_notebook import celula

RAIZ=Path(__file__).resolve().parents[1]


def gerar():
    cells=[celula('markdown', '''# Parte 2 — cluster gerenciado controlado pelo Colab

HDFS, YARN e Spark rodam em VMs Google Cloud Dataproc. O Colab apenas controla
o fluxo, sem Docker nem processamento na sua máquina. Execute antes a coleta
ampliada em Parte2_01_ambiente_ingestao.ipynb e a preparação Google Cloud do README.

É necessário projeto com créditos/faturamento. VMs, discos e bucket têm cobrança.
Não há criação automática: a célula de criação exige CONFIRMAR_CUSTOS=True.
Supabase/MongoDB e seus secrets ficam para etapas futuras. Este fluxo usa cluster
clássico com HDFS/YARN, não Dataproc Serverless.
'''),celula('code',"%pip -q install 'google-cloud-dataproc>=5.23,<6' 'google-cloud-storage>=2.19,<4'\n"),
        celula('markdown','## 1. Autenticar e configurar\n\nUse a conta que tem acesso ao projeto e os mesmos projeto, bucket e região da preparação pelo Cloud Shell. Substitua os placeholders. Preserve PREFIXO se pretende reutilizar o mesmo envio.\n'),
        celula('code','''from pathlib import Path
from datetime import datetime,timezone
from google.colab import auth,drive
auth.authenticate_user()
drive.mount("/content/drive")
RAIZ=Path("/content/drive/MyDrive/Projeto_BigData")
PROJETO="seu-projeto"
BUCKET="seu-bucket"
REGIAO="us-central1"
CLUSTER="anp-parte2"
PREFIXO="anp-parte2/exec-"+datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
CONFIRMAR_CUSTOS=False
PERMITIR_TESTE_VOLUME_MENOR=False
'''),
        celula('code','%%writefile /content/controle_dataproc.py\n'+(RAIZ/'cloud/dataproc.py').read_text(encoding='utf-8')),
        celula('code','%%writefile /content/ingestao_cloud.py\n'+(RAIZ/'cloud/ingestao_job.py').read_text(encoding='utf-8')),
        celula('markdown','## 2. Prévia, sem criar VMs\n\nSão 1 master e 2 workers e2-standard-2, com discos de 100 GB cada, rede interna, exclusão após 30 minutos ociosos e prazo máximo de duas horas. Esses prazos não são um limite financeiro absoluto. O volume é conferido antes de gastar com o cluster.\n'),
        celula('code','''import importlib.util
import json
spec=importlib.util.spec_from_file_location("controle_dataproc","/content/controle_dataproc.py")
controle=importlib.util.module_from_spec(spec)
spec.loader.exec_module(controle)
CONFIG=controle.configuracao(PROJETO,BUCKET,REGIAO,CLUSTER)
print(json.dumps(CONFIG,ensure_ascii=False,indent=2))
COLETA=json.loads((RAIZ/"reports/parte2/ultima_coleta.json").read_text(encoding="utf-8"))
assert COLETA["status"]=="coleta_concluida", "Conclua a coleta."
MANIFESTO=Path(COLETA["manifesto"])
if not MANIFESTO.is_file():
    MANIFESTO=RAIZ/"reports/parte2/coleta"/MANIFESTO.parent.name/"manifesto.json"
print("Registros:",COLETA["linhas"],"Faltantes:",COLETA["linhas_faltantes"])
assert COLETA["meta_atingida"] or PERMITIR_TESTE_VOLUME_MENOR, (
    "Resolva a ampliação antes de criar o cluster, ou habilite conscientemente um teste menor; "
    "o teste menor não cumpre os 50 milhões de linhas."
)
'''),celula('markdown','## 3. Enviar originais ao Cloud Storage\n\nO bucket deve existir. Esta etapa já utiliza armazenamento sujeito a cobrança. Os objetos são identificados por hash, sem sobrescrever conteúdo diferente. O manifesto é publicado após todos os originais.\n'),
        celula('code','''ENVIO=controle.preparar_dados(RAIZ,MANIFESTO,BUCKET,PREFIXO,"/content/ingestao_cloud.py",PROJETO)
print(json.dumps(ENVIO,ensure_ascii=False,indent=2))
'''),celula('markdown','## 4. Criar o cluster\n\nConfira créditos, preços e a configuração. Para executar esta ação, atribua `CONFIRMAR_CUSTOS=True` em uma célula. Não rerode a configuração inteira mudando PREFIXO/envio. A criação usa recursos pagos; ela não é necessária para a coleta ampliada no Colab.\n'),
        celula('code','''cluster=controle.criar_cluster(CONFIG,REGIAO,confirmar_custos=CONFIRMAR_CUSTOS)
print("Cluster criado:",cluster.cluster_name)
print("Interfaces do Component Gateway:",dict(cluster.config.endpoint_config.http_ports))
'''),celula('markdown','## 5. Ingerir e encerrar o cluster\n\nO job verifica hashes, grava originais no HDFS, verifica duas réplicas/blocos, testa Spark/YARN e salva evidências no bucket. Ao terminar ou falhar, a célula tenta excluir o cluster. HDFS desaparece com o cluster; originais e evidências no bucket permanecem e continuam sujeitos à cobrança de armazenamento. Para as próximas fases, recrie/reingira a partir deles. Não feche o Colab durante a execução e confira o encerramento no Console.\n'),
        celula('code','''try:
    job=controle.executar_job(PROJETO,REGIAO,CLUSTER,ENVIO)
    print("Job concluído:",job.reference.job_id)
finally:
    controle.excluir_cluster(PROJETO,REGIAO,CLUSTER)
    print("Cluster excluído. Confira no Console.")
'''),celula('markdown','## 6. Evidências persistidas e volume\n\nUm job concluído não implica que a meta de linhas foi atingida. O resumo verifica o volume separadamente. A prova técnica do Spark e as réplicas não são contadas como registros da ANP.\n'),
        celula('code','''from google.cloud import storage
cliente=storage.Client(project=PROJETO)
blob=cliente.bucket(BUCKET).blob(PREFIXO+"/evidencias/resumo.json")
resumo=json.loads(blob.download_as_text())
print(json.dumps(resumo,ensure_ascii=False,indent=2))
RELATORIOS=RAIZ/"reports/parte2/nuvem"/PREFIXO.split("/")[-1]
RELATORIOS.mkdir(parents=True,exist_ok=True)
for b in cliente.list_blobs(BUCKET,prefix=PREFIXO+"/evidencias/"):
    if not b.name.endswith("/"):
        b.download_to_filename(str(RELATORIOS/Path(b.name).name))
(RELATORIOS/"config_cluster.json").write_text(json.dumps(CONFIG,indent=2),encoding="utf-8")
assert resumo["meta_atingida"],"O mínimo de 50 milhões continua pendente."
'''),celula('markdown','## Encerramento manual\n\nSe o fluxo foi interrompido, confira se o cluster ainda existe e use a função abaixo. Ela só exclui cluster com o rótulo deste projeto. A política automática é proteção adicional; verifique também VMs, discos e bucket no Console.\n'),
        celula('code','''# Execute manualmente se necessário:
# controle.excluir_cluster(PROJETO,REGIAO,CLUSTER)
''')]
    for i,c in enumerate(cells):
        c['id']=f'cluster-nuvem-{i:02d}'
    nb={'nbformat':4,'nbformat_minor':5,'cells':cells,'metadata':{
        'colab':{'name':'Parte2_02_cluster_nuvem.ipynb','provenance':[]},
        'kernelspec':{'display_name':'Python 3','name':'python3','language':'python'},'language_info':{'name':'python'}}}
    (RAIZ/'notebooks/Parte2_02_cluster_nuvem.ipynb').write_text(json.dumps(nb,ensure_ascii=False,indent=1)+'\n',encoding='utf-8')


if __name__=='__main__':
    gerar()
