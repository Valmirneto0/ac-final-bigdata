"""
Exercício 5.1: WordCount com PySpark
Arquivo: ex5_1_spark_wordcount.py
"""

import os
import sys
import time
from pathlib import Path

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from pyspark import SparkContext
from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split, lower, regexp_replace, col, desc
import sys
import os
repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)
from scripts.timing_utils import append_timings

# ==================== ABORDAGEM 1: RDD API ====================

def wordcount_rdd(input_file: str, output_dir: str):
    """
    WordCount usando RDD API (baixo nível)

    TODO: Complete a implementação
    """
    # Inicializa Spark Context
    sc = SparkContext("local[*]", "WordCount RDD")

    try:
        start_time = time.time()

        text_file = sc.textFile(input_file)

        counts = (
            text_file
            .flatMap(lambda line: line.lower().replace(".", "")
                     .replace(",", "")
                     .replace("!", "")
                     .replace("?", "")
                     .split())
            .map(lambda word: (word, 1))
            .reduceByKey(lambda a, b: a + b)
            .sortBy(lambda x: x[1], ascending=False)
        )

        # Mostra top 20
        top_20 = counts.take(20)
        for word, count in top_20:
            print(f"{word:20s}: {count:,}")

        # Salva resultados
        counts.saveAsTextFile(output_dir)

        elapsed = time.time() - start_time
        print(f"\n⏱️  Tempo de execução: {elapsed:.2f} segundos")
        try:
            append_timings(Path(__file__).name, [("wordcount_rdd", elapsed)])
        except Exception:
            pass

    finally:
        sc.stop()


# ==================== ABORDAGEM 2: DATAFRAME API ====================

def wordcount_dataframe(input_file: str, output_dir: str):
    """
    WordCount usando DataFrame API (alto nível - RECOMENDADO)
    """
    spark = SparkSession.builder \
        .appName("WordCount DataFrame") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()

    try:
        start_time = time.time()

        df = spark.read.text(input_file)

        word_counts = (
            df.select(lower(col("value")).alias("line"))
              .select(regexp_replace("line", "[^a-z ]", "").alias("line"))
              .select(explode(split("line", " ")).alias("word"))
              .filter(col("word") != "")
              .groupBy("word")
              .count()
              .orderBy(desc("count"))
        )

        word_counts.show(20, truncate=False)

        # Salva formatado (parquet é mais eficiente)
        word_counts.write.mode("overwrite").parquet(output_dir)

        elapsed = time.time() - start_time
        print(f"\n⏱️  Tempo de execução: {elapsed:.2f} segundos")
        try:
            append_timings(Path(__file__).name, [("wordcount_dataframe", elapsed)])
        except Exception:
            pass

    finally:
        spark.stop()


# ==================== ABORDAGEM 3: SPARK SQL ====================

def wordcount_sql(input_file: str):
    """
    WordCount usando Spark SQL
    """
    spark = SparkSession.builder.appName("WordCount SQL").getOrCreate()

    try:
        df = spark.read.text(input_file)
        df.createOrReplaceTempView("documents")

        word_counts = spark.sql("""
            SELECT word, COUNT(*) as count
            FROM (
                SELECT EXPLODE(
                    SPLIT(
                        REGEXP_REPLACE(LOWER(value), '[^a-z ]', ''),
                        ' '
                    )
                ) AS word
                FROM documents
            ) tmp
            WHERE word <> ''
            GROUP BY word
            ORDER BY count DESC
        """)

        word_counts.show(20, truncate=False)
        try:
            # Measuring SQL approach by counting
            start = time.perf_counter()
            # force action
            spark.sql("SELECT COUNT(*) FROM (SELECT EXPLODE(SPLIT(REGEXP_REPLACE(LOWER(value), '[^a-z ]', ''), ' ')) AS word FROM documents) tmp WHERE word <> ''").collect()
            elapsed = time.perf_counter() - start
            append_timings(Path(__file__).name, [("wordcount_sql", elapsed)])
        except Exception:
            pass

    finally:
        spark.stop()


# ==================== TESTE ====================
if __name__ == "__main__":
    # Cria arquivo de teste
    test_text = """
    Big Data is the future of technology.
    Data Science uses Big Data analytics.
    The future is Data driven and Big.
    Big Data Analytics is important for business.
    Machine Learning needs Big Data.
    """ * 100  # Replica para criar dataset maior

    with open("test_input.txt", "w") as f:
        f.write(test_text)

    print("=" * 80)
    print("EXERCÍCIO 5.1: WORDCOUNT COM PYSPARK")
    print("=" * 80)

    print("\n🔥 Executando WordCount com RDD API...")
    wordcount_rdd("test_input.txt", "output_rdd")

    print("\n🔥 Executando WordCount com DataFrame API...")
    wordcount_dataframe("test_input.txt", "output_dataframe")

    print("\n🔥 Executando WordCount com Spark SQL...")
    wordcount_sql("test_input.txt")
