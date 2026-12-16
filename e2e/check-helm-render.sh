#!/bin/bash

# Render the fink-cd app-of-apps and the fink-broker chart with helm template
# and check which components each storage/HDFS/Kafka combination deploys.
# No cluster needed: this is the only CI-side guard for the switches whose
# real target (an HDFS outside the cluster) is not reachable from a runner.
#
# FINK_CD_DIR: local clone of fink-cd. Default: the fink-cd branch named like
# the current fink-broker branch when it exists, else its default branch,
# cloned in a temporary directory (same resolution as ciux in e2e/argocd.sh).

set -euo pipefail

DIR=$(cd "$(dirname "$0")"; pwd -P)
src_dir=$DIR/..

fink_cd_url="https://github.com/astrolabsoftware/fink-cd.git"
if [ -z "${FINK_CD_DIR:-}" ]; then
    # On a pull_request event the checkout is a detached merge commit, so the
    # branch under test is only known through GITHUB_HEAD_REF.
    branch=${GITHUB_HEAD_REF:-$(git -C "$src_dir" branch --show-current)}
    if ! git ls-remote --exit-code "$fink_cd_url" "refs/heads/$branch" > /dev/null 2>&1; then
        branch=$(git ls-remote --symref "$fink_cd_url" HEAD | sed -n 's|^ref: refs/heads/\(.*\)\tHEAD$|\1|p')
    fi
    FINK_CD_DIR=$(mktemp -d)
    trap 'rm -rf "$FINK_CD_DIR"' EXIT
    git clone --quiet --depth 1 --branch "$branch" "$fink_cd_url" "$FINK_CD_DIR"
fi
echo "Using fink-cd at $FINK_CD_DIR ($(git -C "$FINK_CD_DIR" rev-parse --short HEAD))"

failures=0

# Names of the rendered resources of a kind, one per line.
names() {
    local kind="$1"
    yq -r "select(.kind == \"$kind\") | .metadata.name"
}

# assert <label> <expected names, space separated> <actual names, one per line>
# The yq flavours differ (mikefarah prints a '---' between documents): both
# are supported, so the script runs on a dev host as on a GitHub runner.
assert() {
    local label="$1" expected="$2" actual
    actual=$(echo "$3" | grep -v '^---$' | sort | xargs)
    expected=$(echo "$expected" | tr ' ' '\n' | sort | xargs)
    if [ "$actual" == "$expected" ]; then
        echo "ok   $label"
    else
        echo "FAIL $label"
        echo "     expected: [$expected]"
        echo "     actual:   [$actual]"
        failures=$((failures + 1))
    fi
}

# --- fink-cd app-of-apps ---------------------------------------------------

apps() {
    helm template fink "$FINK_CD_DIR/apps" "$@"
}
operators="zookeeper-operator hdfs-operator commons-operator secret-operator listener-operator"
stackable="$operators hdfs"
common="fink-broker spark-operator strimzi argo-workflows"
incluster_prefix="hdfs://simple-hdfs-namenode-default-0.simple-hdfs-namenode-default.hdfs:8020///user/185"

# The namespaces and secrets the app-of-apps creates itself, as kind/name.
prereqs() {
    yq -r 'select(.kind == "Namespace" or .kind == "Secret") | .kind + "/" + .metadata.name'
}

# The valuesObject handed to the fink-broker chart, as YAML.
broker_values() {
    yq -r 'select(.kind == "Application" and .metadata.name == "fink-broker") | .spec.source.helm.valuesObject'
}

echo "== fink-cd: CI defaults (in-cluster HDFS, kafka, simulator)"
out=$(apps)
assert "applications" "$stackable $common kafka fink-alert-simulator" "$(echo "$out" | names Application)"
assert "Stackable namespace and chart repository" \
    "Namespace/fink-broker Namespace/spark-operator Namespace/stackable-operators Secret/stackable-oci-repo" \
    "$(echo "$out" | prereqs)"
assert "hdfs.external forwarded" "false" "$(echo "$out" | broker_values | yq -r '.hdfs.external')"
assert "in-cluster prefix" "$incluster_prefix" "$(echo "$out" | broker_values | yq -r '.online_data_prefix')"
assert "report reads both HA namenodes" \
    "simple-hdfs-namenode-default-0.simple-hdfs-namenode-default.hdfs:8020,simple-hdfs-namenode-default-1.simple-hdfs-namenode-default.hdfs:8020" \
    "$(echo "$out" | broker_values | yq -r '.report.namenode')"

echo "== fink-cd: CI values, the night run through Argo Workflows"
for variant in noscience science; do
    out=$(apps -f "$FINK_CD_DIR/apps/values-ci-$variant.yaml")
    # The CronWorkflow is deployed, so that workflow.sh --nightly submits from
    # the real object, but it never fires (February 31st)
    assert "$variant: nightly CronWorkflow deployed" "true" \
        "$(echo "$out" | broker_values | yq -r '.nightly.enabled')"
    assert "$variant: nightly run never fires by itself" "1_0_31_2_*" \
        "$(echo "$out" | broker_values | yq -r '.nightly.schedule' | tr ' ' '_')"
    values_file=$(mktemp)
    echo "$out" | broker_values > "$values_file"
    rendered=$(helm template fink-broker "$src_dir/chart" -f "$values_file")
    rm -f "$values_file"
    assert "$variant: CronWorkflow" "nightly" "$(echo "$rendered" | names CronWorkflow)"
    assert "$variant: report run window starts at 00:01" "00:01" \
        "$(echo "$rendered" | yq -r 'select(.kind == "CronJob" and .metadata.name == "report") | .spec.jobTemplate.spec.template.spec.containers[0].args as $a | $a | to_entries[] | select(.value == "--cron") | $a[.key + 1]')"
    assert "$variant: no night in the values, detected from the simulator topic" "null" \
        "$(echo "$out" | broker_values | yq -r '.night')"
    assert "$variant: topic resolved by the job from its night" "sim_ztf_public_{night}" \
        "$(echo "$out" | broker_values | yq -r '.stream2raw.kafka.topic')"
done

echo "== fink-cd: values-cc.yaml (external HDFS)"
out=$(apps -f "$FINK_CD_DIR/apps/values-cc.yaml")
assert "applications" "$common kafka" "$(echo "$out" | names Application)"
assert "no Stackable namespace nor chart repository" "Namespace/fink-broker Namespace/spark-operator" \
    "$(echo "$out" | prereqs)"
assert "hdfs.external forwarded" "true" "$(echo "$out" | broker_values | yq -r '.hdfs.external')"
assert "external prefix" "hdfs://ccmaster1:8020///user/185" \
    "$(echo "$out" | broker_values | yq -r '.online_data_prefix')"
assert "ZTF topic resolved by the job from its night" "ztf_{night}.*" \
    "$(echo "$out" | broker_values | yq -r '.stream2raw.kafka.topic')"
assert "report reads the external namenode" "ccmaster1:8020" \
    "$(echo "$out" | broker_values | yq -r '.report.namenode')"
assert "replication aligned with the production cluster" "2" \
    "$(echo "$out" | broker_values | yq -r '.hdfs.replication')"
assert "no host alias in git" "null" "$(echo "$out" | broker_values | yq -r '.hostAliases')"

echo "== fink-cd: values-cc.yaml with a trigger interval"
out=$(apps -f "$FINK_CD_DIR/apps/values-cc.yaml" --set finkBroker.tinterval=60)
assert "trigger interval forwarded" "60" "$(echo "$out" | broker_values | yq -r '.fink_trigger_update')"

echo "== fink-cd: values-cc.yaml with site-local host aliases"
out=$(apps -f "$FINK_CD_DIR/apps/values-cc.yaml" \
    --set 'hdfs.hostAliases[0].ip=192.0.2.10' --set 'hdfs.hostAliases[0].hostnames[0]=ccmaster1')
assert "host aliases forwarded" "192.0.2.10 ccmaster1" \
    "$(echo "$out" | broker_values | yq -r '.hostAliases[] | (.ip, .hostnames[])')"

echo "== fink-cd: values-cc.yaml with hdfs.external=false (back to in-cluster HDFS)"
out=$(apps -f "$FINK_CD_DIR/apps/values-cc.yaml" --set hdfs.external=false \
    --set hdfs.onlineDataPrefix="$incluster_prefix")
assert "applications" "$stackable $common kafka" "$(echo "$out" | names Application)"
assert "in-cluster prefix" "$incluster_prefix" "$(echo "$out" | broker_values | yq -r '.online_data_prefix')"
assert "datanodes sized for CC" "3" \
    "$(echo "$out" | yq -r 'select(.kind == "Application" and .metadata.name == "hdfs") | .spec.source.helm.valuesObject.dataNode.replicas')"

echo "== fink-cd: values-cc.yaml without kafka"
out=$(apps -f "$FINK_CD_DIR/apps/values-cc.yaml" --set components.kafka=false)
assert "applications" "fink-broker spark-operator argo-workflows" "$(echo "$out" | names Application)"

echo "== fink-cd: Argo Workflows, for the night catch-ups"
out=$(apps)
assert "controller only, workflow RBAC in the fink-broker namespace" "false fink-broker" \
    "$(echo "$out" | yq -r 'select(.kind == "Application" and .metadata.name == "argo-workflows") | .spec.source.helm.valuesObject | (.server.enabled, .controller.workflowNamespaces[])')"
assert "jobs, simulator and Spark operator in the fink-broker namespace" "fink-broker fink-broker fink-broker" \
    "$(echo "$out" | yq -r 'select(.kind == "Application" and (.metadata.name == "fink-broker" or .metadata.name == "fink-alert-simulator")) | .spec.destination.namespace'; \
       echo "$out" | yq -r 'select(.kind == "Application" and .metadata.name == "spark-operator") | .spec.source.helm.valuesObject.spark.jobNamespaces[]')"
out=$(apps --set components.argoWorkflows=false)
assert "applications without Argo Workflows" "$stackable fink-broker spark-operator strimzi kafka fink-alert-simulator" \
    "$(echo "$out" | names Application)"

echo "== fink-cd: storage=s3"
out=$(apps --set storage=s3)
assert "applications" "$common kafka fink-alert-simulator minio-operator minio-tenant" "$(echo "$out" | names Application)"

# Parameter of the workflows submitted by the CronWorkflow, by name.
cron_param() {
    echo "$1" | yq -r 'select(.kind == "CronWorkflow") | .spec.workflowSpec.arguments.parameters[] | select(.name == "'"$2"'") | .value'
}

echo "== fink-cd + fink-broker: nightly run at CC, on the production timetable"
values_file=$(mktemp)
apps -f "$FINK_CD_DIR/apps/values-cc.yaml" -f "$FINK_CD_DIR/apps/values-scheduled.yaml" \
    | broker_values > "$values_file"
out=$(helm template fink-broker "$src_dir/chart" -f "$values_file")
rm -f "$values_file"
assert "no ScheduledSparkApplication" "" "$(echo "$out" | names ScheduledSparkApplication)"
assert "CronWorkflow" "nightly" "$(echo "$out" | names CronWorkflow)"
assert "cron, UTC" "1_0_*_*_* Etc/UTC" \
    "$(echo "$out" | yq -r 'select(.kind == "CronWorkflow") | (.spec.schedules[], .spec.timezone)' | grep -v '^---$' | tr ' ' '_')"
assert "submits the night WorkflowTemplate" "night" \
    "$(echo "$out" | yq -r 'select(.kind == "CronWorkflow") | .spec.workflowSpec.workflowTemplateRef.name')"
assert "today's night, fixed at submission" \
    "{{workflow.creationTimestamp.Y}}{{workflow.creationTimestamp.m}}{{workflow.creationTimestamp.d}}" \
    "$(cron_param "$out" night)"
assert "nightly mode" "nightly" "$(cron_param "$out" mode)"
assert "stops at 20:00 UTC" "20:00" \
    "$(echo "$out" | yq -r 'select(.kind == "WorkflowTemplate") | .spec.templates[] | select(.name == "guard") | .container.args[4]')"
assert "no default night: a catch-up names its night" "null" \
    "$(echo "$out" | yq -r 'select(.kind == "WorkflowTemplate") | .spec.arguments.parameters[] | select(.name == "night") | .value')"
assert "report once the run has stopped" "30_21_*_*_*" \
    "$(echo "$out" | yq -r 'select(.kind == "CronJob" and .metadata.name == "report") | .spec.schedule' | grep -v '^---$' | tr ' ' '_')"

# --- fink-broker chart -----------------------------------------------------

chart() {
    helm template fink-broker "$src_dir/chart" --set report.enabled=true "$@"
}

# Resources tied to HDFS: the pre-install Job creating /user/185 through the
# in-cluster Stackable namenode, and the report, which reads HDFS directly and
# execs into the Kafka pods only (RBAC in the kafka namespace).
hdfs_bound() {
    echo "$1" | yq -r 'select(.kind == "Job" or .kind == "CronJob" or .metadata.name == "fink-report") | .kind + "/" + .metadata.name'
}

# Namespaces the report is granted rights in.
report_rbac_namespaces() {
    echo "$1" | yq -r 'select(.kind == "Role" and .metadata.name == "fink-report") | .metadata.namespace'
}

# NameNode address(es) passed to the report.
report_namenode() {
    echo "$1" | yq -r 'select(.kind == "CronJob") | .spec.jobTemplate.spec.template.spec.containers[0].args as $a | $a | to_entries[] | select(.value == "--namenode") | $a[.key + 1]'
}

echo "== fink-broker: in-cluster HDFS"
out=$(chart)
assert "hdfs-bound resources" "Job/hdfs-init CronJob/report ServiceAccount/fink-report Role/fink-report RoleBinding/fink-report" "$(hdfs_bound "$out")"
assert "report RBAC namespaces" "kafka" "$(report_rbac_namespaces "$out")"
assert "report namenode from online_data_prefix" "simple-hdfs-namenode-default-0.simple-hdfs-namenode-default.hdfs:8020" "$(report_namenode "$out")"

echo "== fink-broker: external HDFS"
out=$(chart --set hdfs.external=true --set online_data_prefix=hdfs://nn.example:8020///user/185)
assert "hdfs-bound resources" "CronJob/report ServiceAccount/fink-report Role/fink-report RoleBinding/fink-report" "$(hdfs_bound "$out")"
assert "report namenode from online_data_prefix" "nn.example:8020" "$(report_namenode "$out")"

echo "== fink-broker: HDFS host aliases and replication"
# Template of the WorkflowTemplate rendered from the chart, by name, as YAML.
wf_template() {
    echo "$1" | yq -r 'select(.kind == "WorkflowTemplate") | .spec.templates[] | select(.name == "'"$2"'")'
}

# SparkApplication manifest created by a step of the WorkflowTemplate.
wf_manifest() {
    echo "$1" | yq -r 'select(.kind == "WorkflowTemplate") | .spec.templates[] | select(.name == "'"$2"'") | .resource.manifest'
}

# Value following an argument of a SparkApplication manifest.
manifest_arg() {
    echo "$1" | yq -r '.spec.arguments as $a | $a | to_entries[] | select(.value == "'"$2"'") | $a[.key + 1]'
}

# Query run on the SparkApplication manifests of the three jobs of the
# WorkflowTemplate, in turn: the manifests are strings, parsed one at a time.
wf_jobs() {
    local job
    for job in stream2raw raw2science distribution; do
        wf_manifest "$1" "$job" | yq -r "$2"
    done
}

out=$(chart --set 'hostAliases[0].ip=192.0.2.10' \
    --set 'hostAliases[0].hostnames[0]=nn.example' --set hdfs.replication=2)
assert "host aliases on driver, executor and report pods" "192.0.2.10 192.0.2.10 192.0.2.10 192.0.2.10 192.0.2.10 192.0.2.10 192.0.2.10" \
    "$(wf_jobs "$out" '(.spec.driver.hostAliases[], .spec.executor.hostAliases[]) | .ip'; \
       echo "$out" | yq -r 'select(.kind == "CronJob") | .spec.jobTemplate.spec.template.spec.hostAliases[] | .ip')"
assert "client replication" "2 2 2" \
    "$(wf_jobs "$out" '.spec.sparkConf["spark.hadoop.dfs.replication"]')"

echo "== fink-broker: HA namenodes"
out=$(chart --set 'report.namenode=nn0:8020\,nn1:8020')
assert "report namenode" "nn0:8020,nn1:8020" "$(report_namenode "$out")"
assert "SPARK_USER kept" "185 185 185 185 185 185" \
    "$(wf_jobs "$out" '(.spec.driver.env[], .spec.executor.env[]) | select(.name == "SPARK_USER") | .value')"

echo "== fink-broker: distribution Kafka security"
# Secret volume, its mount and the JAAS login option of the distribution:
# what the executors need for SCRAM, and must not ask for without it.
jaas() {
    echo "$1" | yq -r '.spec.volumes[]? | .secret.secretName'
    echo "$1" | yq -r '.spec.executor.volumeMounts[]? | .mountPath'
    echo "$1" | yq -r '.spec.executor.javaOptions | test("kafka-jaas.conf")'
}
manifest=$(wf_manifest "$(chart)" distribution)
assert "SASL_PLAINTEXT by default: JAAS secret mounted and loaded" \
    "fink-kafka-jaas /etc/fink-broker true" "$(jaas "$manifest")"
# A Kafka cluster outside the cluster, shared with production (IJCLab)
manifest=$(wf_manifest "$(chart --set distribution.kafka.kafka_security_protocol=PLAINTEXT \
    --set distribution.kafka.out_sockets=kafka.example:24499 \
    --set distribution.kafka.substream_prefix=k8s_fink_)" distribution)
assert "PLAINTEXT: no JAAS secret, mount nor login option" "false" "$(jaas "$manifest")"
assert "PLAINTEXT: protocol, servers and topic prefix" "PLAINTEXT kafka.example:24499 k8s_fink_" \
    "$(for a in -kafka_security_protocol -distribution_servers -substream_prefix; do
           manifest_arg "$manifest" "$a"; done)"

echo "== fink-broker: monitoring"
# Dashboards loaded by the Grafana sidecar, and the streaming metrics they show
dashboards() {
    echo "$1" | yq -r 'select(.kind == "ConfigMap" and .metadata.labels.grafana_dashboard == "1") | .metadata.name'
}
streaming_metrics() {
    wf_jobs "$1" '.spec.sparkConf["spark.sql.streaming.metricsEnabled"]'
}
out=$(chart)
assert "off by default: no dashboard, no PodMonitor" "" \
    "$(dashboards "$out"; echo "$out" | names PodMonitor)"
assert "off by default: no streaming metrics" "null null null" "$(streaming_metrics "$out")"
out=$(chart --set monitoring.enabled=true)
assert "PodMonitor" "fink-broker" "$(echo "$out" | names PodMonitor)"
assert "dashboard" "grafana-dashboard-spark" "$(dashboards "$out")"
assert "streaming metrics of the three jobs" "true true true" "$(streaming_metrics "$out")"
assert "task counters of the three jobs" "true true true" \
    "$(wf_jobs "$out" '.spec.sparkConf["spark.metrics.appStatusSource.enabled"]')"
assert "exporter rules of the three jobs are valid YAML" "5 5 5" \
    "$(for job in stream2raw raw2science distribution; do
           wf_manifest "$out" "$job" | yq -r '.spec.monitoring.prometheus.configuration // ""' \
               | yq -r '.rules | length'
       done)"
# A panel on a metric that no rule exports would stay empty without any error
assert "every Spark metric of the dashboard is exported" "" \
    "$(comm -23 \
        <(grep -oE '(spark|kafka)_[a-z_]+' "$src_dir/chart/files/spark-jobs.json" | sort -u) \
        <(sed -n 's/\$1/failed/; s/^    name: //p' "$src_dir/chart/files/jmx-exporter.yaml" | sort -u))"
# Run names do not sort by date (nightly-rerun-... > nightly-1797...): order the
# runs by creation time, newest first, and keep that order (sort 0)
assert "Run variable: newest run first" "0 query_result(sort_desc(" \
    "$(python3 -c 'import json, sys
v = [v for v in json.load(open(sys.argv[1]))["templating"]["list"] if v["name"] == "run"][0]
print(v["sort"], v["query"]["query"][:23])' "$src_dir/chart/files/spark-jobs.json")"
# Argo step pods are named <run>-<template>-<hash>: only the "Pods" panels count
# them, on purpose (a failed step fails the run); resource panels show Spark pods
assert "resource panels select Spark pods only" "" \
    "$(python3 -c 'import json, sys
def walk(ps):
    for p in ps:
        yield p
        yield from walk(p.get("panels", []))
pods = {"Pods by phase", "Failed pods", "Containers killed for lack of memory"}
for p in walk(json.load(open(sys.argv[1]))["panels"]):
    for t in p.get("targets", []):
        if p["title"] not in pods and "pod=~\"($run)-.*\"" in t["expr"]:
            print(p["title"])' "$src_dir/chart/files/spark-jobs.json")"
# Spark opens new Kafka consumers during a run: per partition, keep the one that
# reported last, whatever its executor
assert "lag of the consumer that reported last" "1" \
    "$(grep -c 'group_left () max by (run, topic, partition) (label_replace(last_over_time(timestamp(kafka_consumer_records_lag' \
       "$src_dir/chart/files/spark-jobs.json")"
assert "dashboard is valid JSON" "fink-spark-jobs" \
    "$(echo "$out" | yq -r 'select(.metadata.name == "grafana-dashboard-spark") | .data["spark-jobs.json"]' \
       | python3 -c 'import json, sys; print(json.load(sys.stdin)["uid"])' 2>/dev/null)"

echo "== fink-cd: values-cc.yaml, Spark sizing (#1291)"
values_file=$(mktemp)
apps -f "$FINK_CD_DIR/apps/values-cc.yaml" | broker_values > "$values_file"
rendered=$(helm template fink-broker "$src_dir/chart" -f "$values_file")
rm -f "$values_file"
# CPU requests from the CPU measured at CC, per job and role
assert "CPU requests" \
    "stream2raw/driver=100m stream2raw/executor=100m raw2science/driver=100m raw2science/executor=250m distribution/driver=150m distribution/executor=150m" \
    "$(for job in stream2raw raw2science distribution; do
           wf_manifest "$rendered" "$job" \
               | yq -r --arg j "$job" '"\($j)/driver=\(.spec.driver.coreRequest)", "\($j)/executor=\(.spec.executor.coreRequest)"'
       done)"
assert "Python profiler of raw2science off at CC by default" "null" \
    "$(apps -f "$FINK_CD_DIR/apps/values-cc.yaml" --set finkBroker.raw2science.pythonProfile=false | broker_values | yq -r '.raw2science.pythonProfile')"
assert "Python profiler of raw2science forwarded" "true" \
    "$(apps -f "$FINK_CD_DIR/apps/values-cc.yaml" --set finkBroker.raw2science.pythonProfile=true | broker_values | yq -r '.raw2science.pythonProfile')"
# Executor at 94% of its 5600Mi limit on 2026-12-14 with 4000m
assert "distribution memory" "driver=5000m executor=5000m" \
    "$(wf_manifest "$rendered" distribution | yq -r '"driver=\(.spec.driver.memory)", "executor=\(.spec.executor.memory)"')"

echo "== fink-broker: Python profiler of raw2science (#1291)"
profiled() {
    for job in stream2raw raw2science distribution; do
        [ "$(wf_manifest "$1" "$job" | yq -r '.spec.sparkConf["spark.python.profile"]')" = "true" ] && echo "$job"
    done
}
out=$(chart --set online_data_prefix=hdfs://nn.example:8020///user/185)
assert "off by default" "" "$(profiled "$out")"
out=$(chart --set online_data_prefix=hdfs://nn.example:8020///user/185 --set raw2science.pythonProfile=true)
assert "on: raw2science only" "raw2science" "$(profiled "$out")"

echo "== fink-broker: WorkflowTemplate running a night"
out=$(chart --set online_data_prefix=hdfs://nn.example:8020///user/185)
assert "template name" "night" "$(echo "$out" | names WorkflowTemplate)"
assert "finished runs deleted after a week, Spark apps and pods with them" "604800" \
    "$(echo "$out" | yq -r 'select(.kind == "WorkflowTemplate") | .spec.ttlStrategy.secondsAfterCompletion')"
assert "night and mode parameters" "night mode" \
    "$(echo "$out" | yq -r 'select(.kind == "WorkflowTemplate") | .spec.arguments.parameters[].name')"
assert "catch-up by default" "catchup" \
    "$(echo "$out" | yq -r 'select(.kind == "WorkflowTemplate") | .spec.arguments.parameters[] | select(.name == "mode") | .value')"
assert "one run per night at a time" "fink-night-{{workflow.parameters.night}}" \
    "$(echo "$out" | yq -r 'select(.kind == "WorkflowTemplate") | .spec.templates[] | select(.name == "night") | .synchronization.mutexes[].name')"
assert "no workflow-level mutex, where the night is not resolved" "null" \
    "$(echo "$out" | yq -r 'select(.kind == "WorkflowTemplate") | .spec.synchronization')"
assert "guard step first, then the three jobs" "guard distribution raw2science stream2raw" \
    "$(echo "$out" | yq -r 'select(.kind == "WorkflowTemplate") | .spec.templates[] | select(.name == "night") | .steps[][].name')"
assert "guard checks the night and computes the deadline" \
    "{{workflow.parameters.mode}} {{workflow.parameters.night}} 18 10 20:00" \
    "$(wf_template "$out" guard | yq -r '.container.args[]')"
assert "guard service account" "fink-workflow" \
    "$(echo "$out" | yq -r 'select(.kind == "WorkflowTemplate") | .spec.serviceAccountName')"
assert "guard RBAC" "ServiceAccount/fink-workflow Role/fink-workflow RoleBinding/fink-workflow" \
    "$(echo "$out" | yq -r 'select(.metadata.name == "fink-workflow") | .kind + "/" + .metadata.name')"
for job in stream2raw raw2science distribution; do
    tmpl=$(wf_template "$out" "$job")
    manifest=$(wf_manifest "$out" "$job")
    assert "$job: created and owned by the workflow" "create true" \
        "$(echo "$tmpl" | yq -r '.resource.action, .resource.setOwnerReference')"
    assert "$job: success and failure conditions" \
        "status.applicationState.state_==_COMPLETED status.applicationState.state_in_(FAILED,SUBMISSION_FAILED)" \
        "$(echo "$tmpl" | yq -r '.resource.successCondition, .resource.failureCondition' | tr ' ' '_')"
    assert "$job: SparkApplication named after the workflow" "SparkApplication {{workflow.name}}-$job" \
        "$(echo "$manifest" | yq -r '.kind, .metadata.name')"
    assert "$job: pinned night" "{{workflow.parameters.night}}" "$(manifest_arg "$manifest" -night)"
    assert "$job: absolute deadline from the guard" "{{inputs.parameters.deadline}}" \
        "$(manifest_arg "$manifest" -exit_at)"
    for param in deadline state; do
        assert "$job: $param handed over by the guard step" "{{steps.guard.outputs.parameters.$param}}" \
            "$(echo "$out" | yq -r 'select(.kind == "WorkflowTemplate") | .spec.templates[] | select(.name == "night") | .steps[][] | select(.name == "'"$job"'") | .arguments.parameters[] | select(.name == "'"$param"'") | .value')"
    done
    assert "$job: night state decided by the guard" "{{inputs.parameters.state}}" \
        "$(manifest_arg "$manifest" -night_state)"
    assert "$job: no duration nor deduced night" "" \
        "$(echo "$manifest" | yq -r '.spec.arguments[] | select(. == "-exit_after" or . == "-night_offset_hours")')"
    assert "$job: same data and checkpoints as the nightly run" "hdfs://nn.example:8020///user/185" \
        "$(manifest_arg "$manifest" -online_data_prefix)"
    assert "$job: no closing hour, the guard decides" "" \
        "$(echo "$manifest" | yq -r '.spec.arguments[] | select(. == "-night_close_hour")')"
    assert "$job: executors named after the run, like its other pods" "{{workflow.name}}-$job" \
        "$(echo "$manifest" | yq -r '.spec.sparkConf["spark.kubernetes.executor.podNamePrefix"]')"
    assert "$job: no Argo CD annotation" "" \
        "$(echo "$manifest" | yq -r '.metadata.annotations // {} | keys[] | select(test("argocd.argoproj.io"))')"
done

echo "== fink-broker: default, nights submitted by hand"
out=$(chart)
assert "no Spark job nor nightly run deployed" "" \
    "$(echo "$out" | yq -r 'select(.kind == "SparkApplication" or .kind == "ScheduledSparkApplication" or .kind == "CronWorkflow") | .metadata.name')"
assert "WorkflowTemplate" "night" "$(echo "$out" | names WorkflowTemplate)"
assert "no default night: a catch-up names its night" "null" \
    "$(echo "$out" | yq -r 'select(.kind == "WorkflowTemplate") | .spec.arguments.parameters[] | select(.name == "night") | .value')"

echo "== fink-broker: nightly run"
out=$(chart --set nightly.enabled=true --set nightly.schedule='5 1 * * *' --set nightly.exitAt=19:00)
assert "CronWorkflow" "nightly" "$(echo "$out" | names CronWorkflow)"
assert "schedule, UTC, one run at a time" "5_1_*_*_* Etc/UTC Forbid" \
    "$(echo "$out" | yq -r 'select(.kind == "CronWorkflow") | (.spec.schedules[], .spec.timezone, .spec.concurrencyPolicy)' | grep -v '^---$' | tr ' ' '_')"
assert "guard deadline" "19:00" \
    "$(wf_template "$out" guard | yq -r '.container.args[4]')"

echo "== fink-broker: storage=s3"
out=$(chart --set storage=s3)
assert "hdfs-bound resources" "" "$(hdfs_bound "$out")"

if [ "$failures" -ne 0 ]; then
    echo "$failures check(s) failed"
    exit 1
fi
echo "All checks passed"
