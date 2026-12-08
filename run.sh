#!/usr/bin/env bash
set -euo pipefail
cd "$HOME/experiment4"
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export SPARK_HOME="$HOME/software/spark-3.5.9-bin-hadoop3"
export HADOOP_CONF_DIR=/usr/local/hadoop/etc/hadoop
export PATH="$JAVA_HOME/bin:/usr/local/hadoop/bin:$PATH"
python3 prepare.py
mkdir -p classes
javac -encoding UTF-8 -cp "$SPARK_HOME/jars/*" -d classes src/Mining.java
jar cf mining.jar -C classes .
hdfs dfsadmin -safemode wait
hdfs dfs -mkdir -p /user/baiye/experiment4/input
hdfs dfs -put -f data/*.txt /user/baiye/experiment4/input/
for name in transactions edge; do
  threshold=2000
  if [ "$name" = edge ]; then threshold=2; fi
  java -Xmx512m -cp "mining.jar:$SPARK_HOME/jars/*" Mining serial "data/$name.txt" "results/$name-serial.txt" "$threshold" | tee "logs/$name-serial.log"
  "$SPARK_HOME/bin/spark-submit" --master yarn --deploy-mode client --class Mining --driver-memory 512m --executor-memory 512m --executor-cores 2 --num-executors 1 --conf spark.dynamicAllocation.enabled=false --conf spark.yarn.am.memory=256m --conf spark.yarn.am.memoryOverhead=128m --conf spark.executor.memoryOverhead=384m --conf spark.executorEnv.JAVA_HOME="$JAVA_HOME" --conf spark.yarn.appMasterEnv.JAVA_HOME="$JAVA_HOME" mining.jar spark "hdfs://localhost:9000/user/baiye/experiment4/input/$name.txt" "hdfs://localhost:9000/user/baiye/experiment4/${name}_spark1" "$threshold" 2>&1 | tee "logs/$name-spark.log"
  hdfs dfs -cat "/user/baiye/experiment4/${name}_spark1/part-*" > "results/$name-spark.txt"
  diff -u "results/$name-serial.txt" "results/$name-spark.txt"
  diff -u "results/$name-oracle.txt" "results/$name-spark.txt"
  echo "PASS: $name serial = Spark = independent Python oracle"
  sha256sum "results/$name-"*.txt
done
echo ALL_TESTS_PASSED
