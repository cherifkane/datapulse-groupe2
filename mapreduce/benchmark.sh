#!/usr/bin/env bash
# Compare Hadoop Streaming (Python) et Spark sur le MÊME CSV, N répétitions.
# Usage : ./mapreduce/benchmark.sh [N=3]
# Sorties : mapreduce/mesures/timings.csv  (+ vérification que les résultats sont identiques)
# Prérequis : export_csv.py déjà exécuté ; commandes hadoop et spark-submit dans le PATH.
set -euo pipefail
N="${1:-3}"
HDFS="${HDFS_URI:-hdfs://namenode:8020}"
IN="$HDFS/datalake/tmp/mr_input"
OUT_MR="$HDFS/datalake/tmp/out_mr"
OUT_SP="$HDFS/datalake/tmp/out_spark"
DIR="$(cd "$(dirname "$0")" && pwd)"
STREAMING_JAR="$(ls "$HADOOP_HOME"/share/hadoop/tools/lib/hadoop-streaming-*.jar | head -1)"
mkdir -p "$DIR/mesures"
OUTCSV="$DIR/mesures/timings.csv"
echo "moteur,repetition,secondes,date_iso" > "$OUTCSV"

now() { date +%s.%N; }

for i in $(seq 1 "$N"); do
  hdfs dfs -rm -r -f -skipTrash "$OUT_MR" >/dev/null 2>&1 || true
  t0=$(now)
  hadoop jar "$STREAMING_JAR" \
    -files "$DIR/mapper.py,$DIR/reducer.py" \
    -mapper "python3 mapper.py" -combiner "python3 reducer.py" -reducer "python3 reducer.py" \
    -input "$IN" -output "$OUT_MR" >/dev/null 2>"$DIR/mesures/mr_run_$i.log"
  t1=$(now)
  echo "mapreduce,$i,$(echo "$t1 - $t0" | bc),$(date -Is)" >> "$OUTCSV"

  hdfs dfs -rm -r -f -skipTrash "$OUT_SP" >/dev/null 2>&1 || true
  t0=$(now)
  spark-submit "$DIR/spark_compare.py" --input "$IN" --output "$OUT_SP" >/dev/null 2>"$DIR/mesures/spark_run_$i.log"
  t1=$(now)
  echo "spark,$i,$(echo "$t1 - $t0" | bc),$(date -Is)" >> "$OUTCSV"
done

# Les deux moteurs doivent produire exactement le même résultat.
diff <(hdfs dfs -cat "$OUT_MR"/part-* | sort) <(hdfs dfs -cat "$OUT_SP"/part-* | sort) \
  && echo "OK : résultats MapReduce et Spark identiques" | tee "$DIR/mesures/verification.txt"
echo "Volume d'entrée : $(hdfs dfs -du -s -h "$IN")" | tee -a "$DIR/mesures/verification.txt"
echo "Mesures dans $OUTCSV"
