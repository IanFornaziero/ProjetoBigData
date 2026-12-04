#!/usr/bin/env bash
# Executar no Google Cloud Shell somente após ativar créditos/faturamento.
set -euo pipefail
PROJECT_ID="${1:?Informe PROJECT_ID}"
REGION="${2:-us-central1}"
BUCKET="${3:?Informe um nome globalmente único para o bucket}"
if [[ "${CONFIRMAR_RECURSOS:-}" != "SIM" ]]; then
  echo 'Revise custos e créditos. Para executar: CONFIRMAR_RECURSOS=SIM bash cloud/preparar_projeto.sh PROJECT_ID REGION BUCKET'
  exit 2
fi
gcloud services enable dataproc.googleapis.com compute.googleapis.com storage.googleapis.com --project="$PROJECT_ID"
gcloud iam service-accounts create anp-dataproc --project="$PROJECT_ID" --display-name='ANP Parte 2'
SA="anp-dataproc@${PROJECT_ID}.iam.gserviceaccount.com"
CONTA="$(gcloud config get-value account)"
gcloud iam service-accounts add-iam-policy-binding "$SA" --project="$PROJECT_ID" --member="user:$CONTA" --role=roles/iam.serviceAccountUser
gcloud projects add-iam-policy-binding "$PROJECT_ID" --member="serviceAccount:$SA" --role=roles/dataproc.worker
gcloud storage buckets create "gs://$BUCKET" --project="$PROJECT_ID" --location="$REGION" --uniform-bucket-level-access
gcloud storage buckets add-iam-policy-binding "gs://$BUCKET" --member="serviceAccount:$SA" --role=roles/storage.objectAdmin
gcloud storage buckets add-iam-policy-binding "gs://$BUCKET" --member="serviceAccount:$SA" --role=roles/storage.legacyBucketReader
gcloud compute networks create anp-dataproc --project="$PROJECT_ID" --subnet-mode=custom
gcloud compute networks subnets create anp-dataproc --project="$PROJECT_ID" --network=anp-dataproc --region="$REGION" --range=10.40.0.0/24 --enable-private-ip-google-access
gcloud compute firewall-rules create anp-dataproc-interno --project="$PROJECT_ID" --network=anp-dataproc --allow=tcp,udp,icmp --source-ranges=10.40.0.0/24 --target-tags=anp-dataproc
echo 'Preparação concluída. O script não criou o cluster nem vinculou uma conta de faturamento.'
