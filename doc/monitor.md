# Monitor fink-broker platform

## Quick start

```bash
# Install fink-broker from scratch, with the monitoring stack, from a checkout
# of the branch
e2e/run.sh -m -s science

# Port forward to grafana
# login as admin with password prom-operator
kubectl port-forward $(kubectl get  pods --selector=app.kubernetes.io/name=grafana -n  monitoring --output=jsonpath="{.items..metadata.name}") -n monitoring  3001:3000

# Run ssh tunnel on workstation for remote access
ssh fink_lpc -L 3001:localhost:3001 -N
# Open URL below in a browser
# login: admin
# password: prom-operator
curl http://localhost:3001
```

With monitoring enabled, the chart deploys the `Fink Spark jobs` dashboard
(`chart/files/spark-jobs.json`), which Grafana loads by itself: pick the run to
look at in its `Run` selector. To change it, edit it in Grafana, then export its
JSON to this file.

The Spark and Kafka metrics published by the jobs are the ones listed in
`chart/files/jmx-exporter.yaml`: a panel on another one needs a rule there first.

## Troubleshoot

```bash
# Check exporter is enabled (<run>: nightly-<id> or catchup-<night>-<id>):
kubectl exec -it -n fink-broker <run>-stream2raw-driver -- curl http://localhost:8090/metrics

# Watch JMX exporter configuration
kubectl exec -it -n fink-broker <run>-stream2raw-driver -- cat /etc/metrics/conf/prometheus.yaml

# Check spark metrics availability in prometheus database:
kubectl run -i --rm --tty shell --image=curlimages/curl -- sh
METRIC_NAME="spark_driver_livelistenerbus_queue_streams_size_type_gauges"
curl "http://prometheus-stack-kube-prom-prometheus.monitoring:9090/api/v1/query?query=$METRIC_NAME"

# Prometheus access:
kubectl port-forward -n monitoring prometheus-prometheus-stack-kube-prom-prometheus-0 9090

# Grafana access:
# login as admin with password prom-operator
kubectl port-forward $(kubectl get  pods --selector=app.kubernetes.io/name=grafana -n  monitoring --output=jsonpath="{.items..metadata.name}") -n monitoring  3000 &
```
