#!/usr/bin/env bash
# Lab 11 Hop, partie 1 : deploiement de Hop Web sur k8s (lab-2-1-deployment.md)
# Lancement depuis ~/work/bigdata : bash lab-11/lab-hop-deploy.sh 2>&1 | tee lab-11/sortie-hop-deploy.txt
set -euo pipefail
cd "$(dirname "$0")/.."
export AWS_PAGER=""

echo "=== Variables"
export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"
eval "$(aws configure export-credentials --profile default --format env)"
echo "$LAB_BUCKET_NAME $AWS_S3_ENDPOINT"
aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/bronze/"

echo "=== Quota"
# quota du namespace : 4 CPU / 4Gi en limites, 1 CPU / 1Gi en requests
# vscode a deja 2 CPU / 2000Mi depuis le lab 10, je ne refais pas le patch (il redemarre le pod et efface ~/.aws)
# Hop demande 2 CPU / 2000Mi donc il faut arreter Trino et Polaris pendant le lab (le PVC de PostgreSQL reste)
kubectl get sts -l app.kubernetes.io/name=vscode-pyspark -o jsonpath='{.items[0].spec.template.spec.containers[0].resources}'
echo
kubectl scale deployment trino-coordinator polaris --replicas=0
kubectl scale statefulset polaris-postgresql --replicas=0
sleep 30
kubectl get pods
kubectl describe resourcequota | grep -E 'limits|requests'

echo "=== Fichiers Hop"
mkdir -p lab_hop
cp ../ece-bigdata-2026-fall/11.hop/lab/server.xml lab_hop/server.xml
grep RemoteIpValve lab_hop/server.xml
kubectl create configmap hop-web-server-xml --from-file=./lab_hop/server.xml \
  --dry-run=client -o yaml | kubectl apply -f -
cat <<YAML >./lab_hop/hop-web.yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: hop-web-data
spec:
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 1Gi
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: hop-web
  labels:
    app.kubernetes.io/name: hop-web
spec:
  replicas: 1
  strategy:
    type: Recreate
  selector:
    matchLabels:
      app.kubernetes.io/name: hop-web
  template:
    metadata:
      labels:
        app.kubernetes.io/name: hop-web
    spec:
      securityContext:
        fsGroup: 501
      containers:
        - name: hop
          image: docker.io/apache/hop-web:2.19.0
          imagePullPolicy: IfNotPresent
          ports:
            - name: http
              containerPort: 8080
              protocol: TCP
          resources:
            requests:
              cpu: 100m
              memory: 512Mi
            limits:
              cpu: "2"
              memory: 2000Mi
          envFrom:
            - secretRef:
                name: hop-s3
          volumeMounts:
            - { name: server-xml, mountPath: /usr/local/tomcat/conf/server.xml, subPath: server.xml }
            - { name: data, mountPath: /home/hop/hop-project }
      volumes:
        - name: server-xml
          configMap: { name: hop-web-server-xml }
        - name: data
          persistentVolumeClaim: { claimName: hop-web-data }
---
apiVersion: v1
kind: Service
metadata:
  name: hop-web
spec:
  type: ClusterIP
  selector:
    app.kubernetes.io/name: hop-web
  ports:
    - name: http
      port: 8080
      targetPort: http
      protocol: TCP
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: hop-web-${KUBERNETES_NAMESPACE}
  annotations:
    nginx.ingress.kubernetes.io/ssl-redirect: "false"
spec:
  ingressClassName: nginx
  rules:
    - host: hop-web-${KUBERNETES_NAMESPACE}.lab.adm.adaltas.cloud
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: hop-web
                port:
                  number: 8080
  tls:
  - hosts:
    - hop-web-${KUBERNETES_NAMESPACE}.lab.adm.adaltas.cloud
YAML

echo "=== Secret S3"
# le pod Hop ne voit pas l'environnement de vscode, les identifiants (temporaires) passent par un Secret
kubectl create secret generic hop-s3 \
  --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
  --from-literal=AWS_SESSION_TOKEN="$AWS_SESSION_TOKEN" \
  --from-literal=AWS_S3_ENDPOINT="$AWS_S3_ENDPOINT" \
  --from-literal=LAB_BUCKET_NAME="$LAB_BUCKET_NAME" \
  --dry-run=client -o yaml | kubectl apply -f -

echo "=== Deploiement"
kubectl apply -f ./lab_hop/hop-web.yaml
kubectl rollout status deployment/hop-web --timeout=10m
kubectl get pods -l app.kubernetes.io/name=hop-web
kubectl get ingress
HOP_WEB_URL="http://hop-web-$KUBERNETES_NAMESPACE.lab.adm.adaltas.cloud"
echo $HOP_WEB_URL
sleep 10
curl -s -o /dev/null -w "%{http_code}\n" http://hop-web:8080/ui
echo "=== Fin"
