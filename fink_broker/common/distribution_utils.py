# Copyright 2019-2026 AstroLab Software
# Author: Abhishek Chauhan, Julien Peloton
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
import pyspark.sql.functions as F
from fink_broker.common.spark_utils import to_avro

from pyspark.sql import DataFrame
from pyspark.sql.functions import struct, lit
from pyspark.sql.avro.functions import to_avro as to_avro_native

from fink_utils.spark import schema_converter
from fink_broker.common.tester import spark_unit_tests


class FakeQuery(object):
    """Mock streaming query"""

    def stop(self):
        return 0


def get_kafka_df(df: DataFrame, key: str, elasticc: bool = False) -> DataFrame:
    """Create and return a df to pubish to Kafka

    For a kafka output the dataframe should have the following columns:
    key: (optional) Using a unique key can prevent reading duplicate data
        as Kafka supports "at least once" write semantics
        and might result in duplicate writing
    value: (required)
    topic: (*optional) if a topic field is not present in the dataframe
        it has to be given while writing to kafka

    This routine groups the DataFrame columns to be published to Kafka into
    a StructType column and convert it into avro(binary).
    To be able to decode the sent Kafka messages, the avro schema is stored
    at schema_path which is passed as an argument.

    Parameters
    ----------
    df: DataFrame
        A Spark DataFrame created after reading the science database (HBase)
    key: str
        Key to decode the alerts.
        Old: fbvsn_fsvsn
        New (>= 2023/01): full schema

    Returns
    -------
    df: DataFrame
        A Spark DataFrame with an avro(binary) encoded Column named "value"
    """
    # Remove the status column before distribution
    cols = df.columns
    if "status" in cols:
        cols.remove("status")

    df = df.select(cols)

    # Create a StructType column in the df for distribution.
    # The contents and schema of the df can change over time
    df_struct = df.select(struct(df.columns).alias("struct"))

    # Convert into avro and save the schema
    if elasticc:
        # The idea is to force the output schema
        # Need better handling of this though...
        jsonschema = open(
            "/home/julien.peloton/elasticc/alert_schema/elasticc.v0_9.brokerClassification.avsc",
            "r",
        ).read()
        df_kafka = df_struct.select(to_avro_native("struct", jsonschema).alias("value"))
    else:
        df_kafka = df_struct.select(to_avro("struct").alias("value"))

    # Add a key based on schema versions
    df_kafka = df_kafka.withColumn("key", lit(key))

    return df_kafka


def counting_topic_name(prefix: str, survey: str, night: str) -> str:
    """Name of the per-night topic that receives every distributed alert

    It shares the prefix of the filter topics, so that a broker distributing
    to a Kafka cluster shared with another broker, under its own prefix
    (e.g. k8s_fink_), does not write to the counting topic of the other one.

    Parameters
    ----------
    prefix: str
        Prefix of the distributed topics (-substream_prefix)
    survey: str
        Survey name, e.g. ztf
    night: str
        Observing night, YYYYMMDD

    Returns
    -------
    out: str
        <prefix><survey>_<night>

    Examples
    --------
    >>> counting_topic_name("fink_", "ztf", "20261130")
    'fink_ztf_20261130'
    >>> counting_topic_name("k8s_fink_", "ztf", "20261130")
    'k8s_fink_ztf_20261130'
    """
    return "{}{}_{}".format(prefix, survey, night)


def push_to_kafka(
    df_in, topicname, cnames, checkpointpath_kafka, tinterval, kafka_cfg, npart=None
):
    """Push data to a Kafka custer

    Parameters
    ----------
    df_in: Spark DataFrame
        Alert DataFrame
    topicname: str
        Name of the Kafka topic to create
    cnames: list of str
        List of columns to transfer in the stream
    checkpointpath_kafka: str
        Path on HDFS/S3 for the checkpoints
    tinterval: int
        Interval in seconds between two micro-batches
    kafka_cfg: dict
        Dictionnary with Kafka parameters
    npart: int, optional
        If not None, the number of partitions.

    Returns
    -------
    out: Streaming DataFrame
    """
    df_in = df_in.selectExpr(cnames)

    # get schema from the streaming dataframe to
    # avoid non-nullable bug #852
    schema = schema_converter.to_avro(df_in.schema)

    df_kafka = get_kafka_df(df_in, key=schema, elasticc=False)

    if (npart is not None) and isinstance(npart, int):
        df_kafka = df_kafka.withColumn(
            "partition", (F.rand(seed=0) * npart).astype("int")
        )

    disquery = (
        df_kafka.writeStream.format("kafka")
        .options(**kafka_cfg)
        .option("topic", topicname)
        .option("checkpointLocation", checkpointpath_kafka + "/" + topicname)
        .trigger(processingTime="{} seconds".format(tinterval))
        .start()
    )

    return disquery


if __name__ == "__main__":
    """ Execute the test suite with SparkSession initialised """

    # Run the Spark test suite
    spark_unit_tests(globals())
