"""Controle do cluster gerenciado pelo Colab. Não lê secrets dos bancos."""
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path


def configuracao(projeto, bucket, regiao='us-central1', nome='anp-parte2', imagem='2.2.89-ubuntu22'):
    if not re.fullmatch(r'[a-z][a-z0-9-]{4,28}[a-z0-9]',projeto) or projeto.startswith('seu-'):
        raise ValueError('Informe o ID real do projeto Google Cloud.')
    if not re.fullmatch(r'[a-z0-9][a-z0-9.-]{1,220}[a-z0-9]',bucket) or bucket.startswith('seu-'):
        raise ValueError('Informe o nome real do bucket, sem gs://.')
    if not re.fullmatch(r'[a-z][a-z0-9-]+',regiao) or not re.fullmatch(r'[a-z][a-z0-9-]{1,49}',nome):
        raise ValueError('Confira região e nome do cluster.')
    disco={'boot_disk_type':'pd-standard','boot_disk_size_gb':100}
    return {'project_id':projeto,'cluster_name':nome,'labels':{'projeto-anp':'parte2'},'config':{
        'config_bucket':bucket,'temp_bucket':bucket,
        'gce_cluster_config':{
            'subnetwork_uri':f'projects/{projeto}/regions/{regiao}/subnetworks/anp-dataproc',
            'internal_ip_only':True,'tags':['anp-dataproc'],
            'service_account':f'anp-dataproc@{projeto}.iam.gserviceaccount.com',
            'service_account_scopes':['https://www.googleapis.com/auth/cloud-platform']},
        'master_config':{'num_instances':1,'machine_type_uri':'e2-standard-2','disk_config':disco.copy()},
        'worker_config':{'num_instances':2,'machine_type_uri':'e2-standard-2','disk_config':disco.copy()},
        'software_config':{'image_version':imagem,'properties':{'hdfs:dfs.replication':'2'}},
        'endpoint_config':{'enable_http_port_access':True},
        'lifecycle_config':{'idle_delete_ttl':{'seconds':1800},'auto_delete_ttl':{'seconds':7200}}}}


def criar_cluster(config,regiao,confirmar_custos=False):
    if not confirmar_custos:
        raise PermissionError('Criação não executada. Confira créditos, preços e configuração e habilite CONFIRMAR_CUSTOS.')
    from google.cloud import dataproc_v1
    client=dataproc_v1.ClusterControllerClient(client_options={'api_endpoint':f'{regiao}-dataproc.googleapis.com:443'})
    # Não adota silenciosamente um cluster existente nem altera sua configuração.
    op=client.create_cluster(request={'project_id':config['project_id'],'region':regiao,'cluster':config})
    return op.result(timeout=1800)


def excluir_cluster(projeto,regiao,nome):
    from google.cloud import dataproc_v1
    from google.api_core.exceptions import NotFound
    client=dataproc_v1.ClusterControllerClient(client_options={'api_endpoint':f'{regiao}-dataproc.googleapis.com:443'})
    try:
        cluster=client.get_cluster(request={'project_id':projeto,'region':regiao,'cluster_name':nome})
    except NotFound:
        return False  # Pode já ter sido excluído pela política automática.
    if cluster.labels.get('projeto-anp')!='parte2':
        raise ValueError('Recusada exclusão de cluster sem o rótulo deste projeto.')
    try:
        client.delete_cluster(request={'project_id':projeto,'region':regiao,'cluster_name':nome}).result(timeout=1200)
    except NotFound:
        return False
    return True


def preparar_dados(raiz,manifesto,bucket,prefixo,arquivo_job,projeto):
    """Envia originais e manifesto antes de iniciar VMs; não altera a bronze."""
    from google.cloud import storage
    if not re.fullmatch(r'anp-parte2/[a-zA-Z0-9_-]+',prefixo):
        raise ValueError('Use prefixo anp-parte2/ID_DA_EXECUCAO, sem barras adicionais.')
    raiz=Path(raiz).resolve()
    registros=json.loads(Path(manifesto).read_text(encoding='utf-8'))
    if not registros or any(r.get('status')!='concluido' for r in registros):
        raise ValueError('A coleta precisa estar concluída antes do envio.')
    cliente=storage.Client(project=projeto); destino=cliente.bucket(bucket)
    linhas=sum(c['linhas'] for r in registros for c in r['csvs'])
    for i,r in enumerate(registros,1):
        p=Path(r['arquivo_original'])
        if not p.is_file():
            p=raiz/'data/bronze/anp/originais'/r['recurso_id']/p.name
        digest=hashlib.sha256()
        with p.open('rb') as entrada:
            for bloco in iter(lambda:entrada.read(8*1024*1024),b''):
                digest.update(bloco)
        if digest.hexdigest()!=r['download']['sha256']:
            raise ValueError('Hash diverge da coleta: '+str(p))
        # Endereço por conteúdo: revisões da fonte não sobrescrevem bytes anteriores.
        chave=f"{prefixo}/originais/{r['recurso_id']}/{digest.hexdigest()}/{p.name}"
        blob=destino.blob(chave)
        print(f'Enviando original {i}/{len(registros)}: {p.name}',flush=True)
        if not blob.exists():
            blob.metadata={'sha256':digest.hexdigest()}
            blob.upload_from_filename(str(p),if_generation_match=0,timeout=600)
        else:
            blob.reload()
            if blob.size!=p.stat().st_size or (blob.metadata or {}).get('sha256')!=digest.hexdigest():
                raise ValueError('Objeto existente diverge do hash/tamanho esperado: '+chave)
        r['gcs_arquivo']=f'gs://{bucket}/{chave}'
    destino.blob(prefixo+'/manifesto.json').upload_from_string(json.dumps(registros,ensure_ascii=False),content_type='application/json')
    destino.blob(prefixo+'/ingestao_job.py').upload_from_filename(str(arquivo_job))
    return {'manifesto_gcs':f'gs://{bucket}/{prefixo}/manifesto.json',
            'script_gcs':f'gs://{bucket}/{prefixo}/ingestao_job.py',
            'relatorios_gcs':f'gs://{bucket}/{prefixo}/evidencias','linhas':linhas,
            'meta_atingida':linhas>=50_000_000}


def executar_job(projeto,regiao,nome,envio):
    from google.cloud import dataproc_v1
    client=dataproc_v1.JobControllerClient(client_options={'api_endpoint':f'{regiao}-dataproc.googleapis.com:443'})
    job={'placement':{'cluster_name':nome},'pyspark_job':{
        'main_python_file_uri':envio['script_gcs'],
        'args':['--manifesto',envio['manifesto_gcs'],'--relatorios',envio['relatorios_gcs']],
        'properties':{'spark.executor.instances':'2','spark.executor.cores':'1',
                      'spark.executor.memory':'1g','spark.driver.memory':'1g',
                      'spark.dynamicAllocation.enabled':'false'}}}
    op=client.submit_job_as_operation(request={'project_id':projeto,'region':regiao,'job':job})
    return op.result(timeout=7200)
