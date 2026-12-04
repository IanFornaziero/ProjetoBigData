"""Teste técnico do Spark sobre YARN; suas 1.000 linhas NÃO são dados da ANP."""
import json
import time
from datetime import datetime,timezone
from pathlib import Path

from pyspark.sql import SparkSession

spark=SparkSession.builder.appName('ANP-Parte2-Etapa1-VerificarAmbiente').getOrCreate()
try:
    if spark.sparkContext.master!='yarn':
        raise RuntimeError('O teste precisa rodar sobre YARN, não local[*].')
    inicio=time.perf_counter()
    total=spark.range(1000).repartition(4).count()
    if total!=1000:
        raise RuntimeError('Contagem do teste técnico não confere.')
    saida=Path('/workspace/reports/parte2/ambiente')
    saida.mkdir(parents=True,exist_ok=True)
    resultado={'spark':spark.version,'master':spark.sparkContext.master,
        'application_id':spark.sparkContext.applicationId,'linhas_teste':total,
        'segundos':time.perf_counter()-inicio,'consulta_utc':datetime.now(timezone.utc).isoformat(),
        'nota':'Teste técnico isolado; não integra a Bronze nem a meta de 50 milhões de registros reais.'}
    (saida/'spark_yarn.json').write_text(json.dumps(resultado,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps(resultado,ensure_ascii=False,indent=2))
finally:
    spark.stop()
