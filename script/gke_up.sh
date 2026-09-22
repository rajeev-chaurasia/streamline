#!/usr/bin/env bash
# Creates the GKE evidence cluster and installs everything around the jobs:
# Strimzi Kafka, the Flink operator, CloudNativePG for the catalog, Trino and
# a lean Prometheus. Without APPLY=1 it stops after writing the Terraform plan,
# so the plan is read before anything is created.
set -euo pipefail
cd "$(dirname "$0")/.."
# A kubeconfig of its own: other projects on this machine switch the
# shared current context, which once sent an install to a local cluster.
export KUBECONFIG=$PWD/var/kubeconfig
PROJECT=${PROJECT:?set PROJECT}
VERSION=${VERSION:-$(git rev-parse --short HEAD)}
TF=(terraform -chdir=deploy/terraform)

if [ "${PLATFORM_ONLY:-}" != 1 ]; then
  "${TF[@]}" init -input=false >/dev/null
  "${TF[@]}" plan -input=false -var "project=$PROJECT" -out=tfplan >/dev/null
  "${TF[@]}" show -no-color tfplan | grep -E '^Plan:|will be (created|destroyed|updated)|must be replaced' || true
  if "${TF[@]}" show -no-color tfplan | grep -qE 'must be replaced|will be destroyed'; then
    echo "the plan replaces or destroys existing resources; review it with terraform show before applying" >&2
    exit 1
  fi
  if [ "${APPLY:-}" != 1 ]; then
    echo "plan written to deploy/terraform/tfplan; read it, then rerun with APPLY=1" >&2
    exit 0
  fi
  "${TF[@]}" apply -input=false tfplan
fi

REGISTRY=$("${TF[@]}" output -raw registry)
BUCKET=$("${TF[@]}" output -raw lake_bucket)
WORKLOAD_SA=$("${TF[@]}" output -raw workload_service_account)
mkdir -p var
eval "$("${TF[@]}" output -raw get_credentials)"

if ! gcloud artifacts docker images describe "$REGISTRY/tools:$VERSION" >/dev/null 2>&1; then
  gcloud builds submit --project "$PROJECT" --region us-central1 --config deploy/cloudbuild.yaml \
    --service-account "$("${TF[@]}" output -raw build_service_account)" \
    --gcs-source-staging-dir "gs://$("${TF[@]}" output -raw build_bucket)/source" \
    --substitutions "_REGISTRY=$REGISTRY,_VERSION=$VERSION" .
fi

helm repo add strimzi https://strimzi.io/charts >/dev/null 2>&1 || true
helm repo add flink-operator https://downloads.apache.org/flink/flink-kubernetes-operator-1.16.1/ >/dev/null 2>&1 || true
helm repo add cnpg https://cloudnative-pg.github.io/charts >/dev/null 2>&1 || true
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts >/dev/null 2>&1 || true
helm repo add trino https://trinodb.github.io/charts >/dev/null 2>&1 || true
helm repo update >/dev/null

sed "s|WORKLOAD_SA|$WORKLOAD_SA|" deploy/k8s/base.yaml | kubectl apply -f - >/dev/null
system=(--set nodeSelector.streamline\\.dev/pool=system)
# Strimzi's generated NetworkPolicies are allow rules, and allow rules add
# up: they would let traffic past the policy that isolates a broker in the
# Kafka fault runs.
helm upgrade --install strimzi strimzi/strimzi-kafka-operator -n strimzi --create-namespace --version 1.3.1 \
  --set watchNamespaces='{streamline}' --set generateNetworkPolicy=false "${system[@]}" --wait
# No admission webhook, so the operator does not need cert-manager.
helm upgrade --install flink-operator flink-operator/flink-kubernetes-operator -n flink-operator --create-namespace \
  --version 1.16.1 --set webhook.create=false --set watchNamespaces='{streamline}' "${system[@]}" --wait
helm upgrade --install cnpg cnpg/cloudnative-pg -n cnpg-system --create-namespace --version 0.29.2 "${system[@]}" --wait
helm upgrade --install monitoring prometheus-community/kube-prometheus-stack -n monitoring --create-namespace \
  --version 94.2.2 -f deploy/k8s/prometheus-values.yaml --wait --timeout 10m

kubectl apply -f deploy/k8s/postgres.yaml >/dev/null
kubectl -n streamline wait cluster.postgresql.cnpg.io/lake --for=condition=Ready --timeout=10m
USER=$(kubectl -n streamline get secret lake-app -o jsonpath='{.data.username}' | base64 -d)
PASS=$(kubectl -n streamline get secret lake-app -o jsonpath='{.data.password}' | base64 -d)
kubectl -n streamline create secret generic lake-properties --dry-run=client -o yaml --from-literal=lake.properties="uri=jdbc:postgresql://lake-rw.streamline:5432/lake
jdbc.user=$USER
jdbc.password=$PASS
warehouse=gs://$BUCKET/warehouse
io-impl=org.apache.iceberg.gcp.gcs.GCSFileIO
" | kubectl apply -f - >/dev/null
kubectl -n streamline create secret generic lake-trino --dry-run=client -o yaml \
  --from-literal=LAKE_USER="$USER" --from-literal=LAKE_PASSWORD="$PASS" | kubectl apply -f - >/dev/null

# Trino's catalog cannot create Iceberg's tables, so a fresh database gets
# them from the harness before anything queries it.
kubectl -n streamline delete job init-catalog --ignore-not-found >/dev/null
kubectl apply -f - >/dev/null <<YAML
apiVersion: batch/v1
kind: Job
metadata: {name: init-catalog, namespace: streamline}
spec:
  backoffLimit: 0
  template:
    spec:
      serviceAccountName: streamline
      restartPolicy: Never
      nodeSelector: {streamline.dev/pool: system}
      containers:
        - name: main
          image: $REGISTRY/tools:$VERSION
          command: [java, -cp, /opt/streamline/harness.jar, streamline.harness.Main, init-catalog,
            --lake, /etc/streamline/lake.properties]
          volumeMounts: [{name: lake, mountPath: /etc/streamline}]
      volumes: [{name: lake, secret: {secretName: lake-properties}}]
YAML
kubectl -n streamline wait job/init-catalog --for=condition=Complete --timeout=5m
kubectl -n streamline logs job/init-catalog

kubectl apply -f deploy/k8s/kafka.yaml >/dev/null
kubectl -n streamline wait kafka/kafka --for=condition=Ready --timeout=15m
mkdir -p var && sed "s|LAKE_BUCKET|$BUCKET|" deploy/k8s/trino-values.yaml > var/trino-values.yaml
helm upgrade --install trino trino/trino -n streamline --version 1.45.0 -f var/trino-values.yaml --wait --timeout 10m
kubectl apply -f deploy/k8s/flink-podmonitor.yaml >/dev/null
kubectl -n streamline get pods -o wide
