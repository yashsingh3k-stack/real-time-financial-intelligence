#!/bin/bash
# Run the hardened streaming processor via spark-submit with Kafka connector jars.
# Uses isolated test topic and output paths — does NOT touch production data.
#
# Environment variables (ALL REQUIRED — the Python harness has no defaults):
#   TEST_KAFKA_TOPIC      Kafka topic to subscribe to (must be isolated)
#   TEST_HDFS_BASE        HDFS output base directory (must be under
#                         /financial-intelligence/testing/ and must not exist)
#   TEST_CHECKPOINT       Spark checkpoint location (must be under TEST_HDFS_BASE
#                         and must not exist)
set -euo pipefail

if [ -z "${TEST_KAFKA_TOPIC:-}" ] || [ -z "${TEST_HDFS_BASE:-}" ] || [ -z "${TEST_CHECKPOINT:-}" ]; then
    echo "ERROR: TEST_KAFKA_TOPIC, TEST_HDFS_BASE and TEST_CHECKPOINT must all be set." >&2
    echo "There are no defaults — supplying them is what keeps this from touching production." >&2
    exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

KAFKA_JARS=(
    "/home/yash/.ivy2/cache/org.apache.spark/spark-sql-kafka-0-10_2.12/jars/spark-sql-kafka-0-10_2.12-3.5.6.jar"
    "/home/yash/.ivy2/jars/org.apache.spark_spark-token-provider-kafka-0-10_2.12-3.5.6.jar"
    "/home/yash/.ivy2/cache/org.apache.kafka/kafka-clients/jars/kafka-clients-3.4.1.jar"
    "/home/yash/.ivy2/cache/org.apache.commons/commons-pool2/jars/commons-pool2-2.11.1.jar"
    "/home/yash/.ivy2/cache/org.lz4/lz4-java/jars/lz4-java-1.8.0.jar"
    "/home/yash/.ivy2/cache/org.slf4j/slf4j-api/jars/slf4j-api-2.0.7.jar"
)

JARS_PATH="$(IFS=,; echo "${KAFKA_JARS[*]}")"

cd "$PROJECT_ROOT"
exec /home/yash/spark311env/bin/spark-submit \
    --master local[2] \
    --jars "$JARS_PATH" \
    "$SCRIPT_DIR/test_hardened_stream.py" "$@"