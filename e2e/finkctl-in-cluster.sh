#!/bin/bash

# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# Run a Kafka-reading finkctl command inside the cluster, where the
# distribution's Kafka is reachable, as the report CronJob runs: same image,
# same Kafka arguments (those of the distribution) and same credentials env,
# read from the deployed CronJob. Stdin is forwarded; finkctl's output and
# exit code are returned.
#
# Usage: finkctl-in-cluster.sh <finkctl args...>

set -euo pipefail

ns="fink-broker"

if ! container=$(kubectl -n "$ns" get cronjob report \
    -o jsonpath='{.spec.jobTemplate.spec.template.spec.containers[0]}'); then
  echo "ERROR: no report CronJob in $ns (report.enabled, storage=hdfs)" 1>&2
  exit 1
fi

# One --arg per finkctl argument: jq would parse "--args" values as options.
args="[]"
for a in "$@"; do
  args=$(jq -c --arg a "$a" '. + [$a]' <<< "$args")
done

overrides=$(jq -c --argjson args "$args" '
  .args as $r
  | [range(0; $r | length) | select($r[.] | IN("--kafka-bootstrap", "--kafka-protocol", "--topic-prefix"))
     | $r[.], $r[. + 1]] as $kafka
  | {spec: {containers: [{name: "finkctl", image: .image, stdin: true, stdinOnce: true,
      env: (.env // []), args: ($kafka + $args)}]}}' <<< "$container")
image=$(jq -r '.spec.containers[0].image' <<< "$overrides")

kubectl run "finkctl-$(date +%s)-$RANDOM" -n "$ns" --rm -i --quiet \
  --restart=Never --pod-running-timeout=5m --image="$image" --overrides="$overrides"
