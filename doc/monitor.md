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

## Profile the science modules of raw2science

raw2science spends most of a batch inside the Python UDFs of the science
modules, which Spark runs as one stage: the Spark UI and the dashboard cannot
tell which module takes the time. The Python profiler can (#1291).

```bash
# 1. Enable it for the next runs, in git: fink-cd apps/values-<site>.yaml
#    finkBroker:
#      raw2science:
#        pythonProfile: true
#    then let Argo CD sync (or e2e/argocd.sh -i <site>). The next nightly run
#    or catch-up is profiled. A night already done by its checkpoints reads
#    nothing: profile a night with data.

# 2. When the run has ended, read the profile in the raw2science driver log
#    (<run>: nightly-<id> or catchup-<night>-<id>). The driver pod is kept 7 days.
kubectl logs -n fink-broker <run>-raw2science-driver > raw2science-profile.log
# One block per UDF, sorted by internal time then cumulative time. Network
# waits show as cumulative time in socket/ssl/requests calls under a module.

# 3. Disable it again in git (pythonProfile: false).
```

cProfile traces every Python call: CPU-bound Python code runs slower while it
is on, network and I/O waits are not inflated. Pandas UDFs with iterators as
input or output are not profiled (PySpark prints a warning). The profile is
printed only if the driver exits normally (end of the night or of a
catch-up), not if the pod is killed.
