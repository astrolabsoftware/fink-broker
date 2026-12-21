#!/bin/bash
# Copyright 2019-2026 AstroLab Software
# Author: Julien Peloton
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
source ${HOME}/.bash_profile

message_help="./check_results <--night NIGHT> <--survey SURVEY> <--telegram>"

# Grab the command line arguments
while [ "$#" -gt 0 ]; do
  case "$1" in
    -h)
        echo -e "$message_help"
        exit
        ;;
    --night)
        NIGHT="$2"
        shift 2
        ;;
    --survey)
        SURVEY="$2"
        shift 2
        ;;
    --telegram)
        TELEGRAM=true
        shift 1
        ;;
  esac
done

broadcastMessage () {
    if [[ $TELEGRAM == true ]]; then
        curl -X POST -d 'chat_id=@fink_bot_error' -d "text=$1" https://api.telegram.org/bot"$FINK_TG_TOKEN"/sendMessage
    else
        echo "$1"
    fi
}

if [[ -z "$NIGHT" ]]; then
    NIGHT=$(date +"%Y%m%d")
fi

if [[ -z "$SURVEY" ]]; then
    echo "You need to set --survey to ztf or rubin"
    exit
fi

FILES=$(/usr/bin/ls "$FINK_HOME"/broker_logs/*"${NIGHT}"*)

if [[ -z "$FILES" ]]; then
    broadcastMessage "[${SURVEY}] Nothing found for $NIGHT"
    exit
fi

newline=$'\n'
MESSAGE=""
for file in $FILES; do
    isPythonProblem=$(grep -n Traceback "$file")
    if [[ $isPythonProblem != "" ]]; then
        MESSAGE+="[${SURVEY}] SPARK FAILURE: $(basename $file) $newline"
    fi

    isPythonBuildProblem=$(grep -n "error: \[Errno 2\] No such file or directory" "$file")
    if [[ $isPythonBuildProblem != "" ]]; then
        MESSAGE+="[${SURVEY}] PYTHON BUILD FAILURE: $(basename $file) $newline"
    fi

    isJsonProblem=$(grep -n JSONDecodeError "$file")
    if [[ $isJsonProblem != "" ]]; then
        MESSAGE+="[${SURVEY}] JSON FAILURE: $(basename $file) $newline"
    fi

    isHdfsProblem=$(grep -n "Name node is in safe mode" "$file")
    if [[ $isHdfsProblem != "" ]]; then
        MESSAGE+="[${SURVEY}] HDFS FAILURE: $(basename $file) $newline"
    fi

    isHdfsProblem=$(grep -n "Dead nodes" "$file")
    if [[ $isHdfsProblem != "" ]]; then
        MESSAGE+="[${SURVEY}] HDFS FAILURE: $(basename $file) $newline"
    fi

    isDiskProblem=$(grep -n "No space left on device" "$file")
    if [[ $isDiskProblem != "" ]]; then
        MESSAGE+="[${SURVEY}] LOCALHOME IS FULL: $(basename $file) $newline"
    fi

    isHbaseProblem=$(grep -n "RetriesExhaustedWithDetailsException" "$file")
    if [[ $isHbaseProblem != "" ]]; then
        MESSAGE+="[${SURVEY}] HBase FAILURE: $(basename $file) $newline"
        hasProcessed=$(grep -n "alerts pushed to HBase" "$file")
        if [[ $hasProcessed != "" ]]; then
            MESSAGE+="|--> PUSHED OK $newline"
        fi
        hasProcessed=$(grep -n "Output Path is null in commitJob" "$file")
        if [[ $hasProcessed != "" ]]; then
            MESSAGE+="|--> PUSHED OK $newline"
        fi
    fi
done

YEAR=${NIGHT:0:4}
MONTH=${NIGHT:4:2}
DAY=${NIGHT:6:2}

if [[ -z "$MESSAGE" ]]; then
    # At this point we know there is no problem found
    # So we check if data arrived
    DATA_MESSAGE=""
    isRawEmpty=$(hdfs dfs -count online/raw/${NIGHT} 2> /dev/null | awk '{print $2}')
    if [[ $isRawEmpty > 0 ]]; then
        # Good we have raw data - check if we have science data
        isSciEmpty=$(hdfs dfs -count online/science/${NIGHT} 2> /dev/null | awk '{print $2}')
        if [[ $isSciEmpty > 0 ]]; then
            # we have raw & science data
            DATA_MESSAGE+="[${SURVEY}] $NIGHT is ongoing with no problem $newline"
        else
            # We have raw data but not science
            DATA_MESSAGE+="[${SURVEY}] $NIGHT raw data is present, but science is missing $newline"
        fi
    else
        # check data has not been aggregated
        isAggEmpty=$(hdfs dfs -count archive/science/year=${YEAR}/month=${MONTH}/day=${DAY} 2> /dev/null | awk '{print $2}')
        if [[ $isAggEmpty > 0 ]]; then
            # We have aggregated data
            DATA_MESSAGE+="[${SURVEY}] $NIGHT is complete $newline"
        else
            DATA_MESSAGE+="[${SURVEY}] $NIGHT data did not arrive $newline"
        fi
    fi
    broadcastMessage "${DATA_MESSAGE}"
else
    broadcastMessage "$MESSAGE"
fi
