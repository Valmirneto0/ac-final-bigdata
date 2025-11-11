"""
Exercício 5.2: Análise de Logs com PySpark
Arquivo: ex5_2_spark_logs.py

Descrição:
 - Faz parsing de um log no formato Common/Combined Log Format
 - Executa várias análises (top URLs, distribuição de status, bandwidth por URL,
   acessos por hora, IPs únicos por hora e taxa de erros)

Uso:
  python ex5_2_spark_logs.py --log-file path/to/access.log
Se nenhum arquivo for informado, o script cria um `sample_access.log` em
`exercicio5/` com algumas linhas de teste e executa a análise sobre ele.

Requisitos:
  - PySpark instalado no ambiente Python

"""
import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    regexp_extract, col, count, desc, hour,
    to_timestamp, sum as spark_sum, round as spark_round, countDistinct
)
from pyspark.sql.types import IntegerType
import time
from pathlib import Path
import sys
import os
repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)
from scripts.timing_utils import append_timings


def analyze_logs_spark(log_file: str):
    """
    Análise completa de logs usando PySpark

    Entradas:
      log_file: caminho para arquivo de log em formato comum (Common Log Format)
    Saídas: prints das análises no stdout via Spark show()
    """
    t0 = time.perf_counter()
    spark = SparkSession.builder \
        .appName("Log Analysis") \
        .config("spark.driver.memory", "4g") \
        .master("local[*]") \
        .getOrCreate()
    t_spark_start = time.perf_counter() - t0

    try:
        # Lê arquivo de logs (cada linha como 'value')
        t_read0 = time.perf_counter()
        logs_df = spark.read.text(log_file)
        # FORÇA leitura/parsing básico
        _ = logs_df.count()
        t_read = time.perf_counter() - t_read0

        # Parse logs usando regexp_extract
        # Padrão aproximado: IP - - [timestamp] "METHOD URL PROTOCOL" STATUS SIZE
        t_transform0 = time.perf_counter()
        parsed_logs = logs_df.select(
            regexp_extract('value', r'^(\S+)', 1).alias('ip'),
            regexp_extract('value', r'\[(.*?)\]', 1).alias('timestamp_raw'),
            regexp_extract('value', r'"(\S+)', 1).alias('method'),
            regexp_extract('value', r'"\S+ (\S+)', 1).alias('url'),
            regexp_extract('value', r'" (\d{3})', 1).cast(IntegerType()).alias('status'),
            regexp_extract('value', r'" \d{3} (\d+)', 1).cast(IntegerType()).alias('size')
        )

        # Converte timestamp — timestamps em logs Apache geralmente têm timezone
        # Ex: 10/Oct/2000:13:55:36 -0700
        # Usamos o formato com timezone 'dd/MMM/yyyy:HH:mm:ss Z'
        parsed_logs = parsed_logs.withColumn(
            'timestamp_dt',
            to_timestamp('timestamp_raw', 'dd/MMM/yyyy:HH:mm:ss Z')
        )
        # força execução das transformações
        _ = parsed_logs.count()
        t_transform = time.perf_counter() - t_transform0

        # Registra view temporária para consultas SQL
        parsed_logs.createOrReplaceTempView("logs")

        # ===== ANÁLISE 1: URLs MAIS ACESSADAS =====
        print("\n📊 TOP 10 URLs MAIS ACESSADAS:")
        print("-" * 80)
        t_query0 = time.perf_counter()
        top_urls = spark.sql("""
            SELECT url, COUNT(*) as access_count
            FROM logs
            WHERE url IS NOT NULL AND url != ''
            GROUP BY url
            ORDER BY access_count DESC
            LIMIT 10
        """)
        top_urls.show(truncate=False)
        t_query_top_urls = time.perf_counter() - t_query0

        # ===== ANÁLISE 2: DISTRIBUIÇÃO DE STATUS HTTP =====
        print("\n📊 DISTRIBUIÇÃO DE STATUS HTTP:")
        print("-" * 80)
        t_query0 = time.perf_counter()
        status_dist = spark.sql("""
            SELECT status, COUNT(*) as count,
                   ROUND(COUNT(*) * 100.0 / (SELECT COUNT(*) FROM logs WHERE status IS NOT NULL), 2) as percentage
            FROM logs
            WHERE status IS NOT NULL
            GROUP BY status
            ORDER BY count DESC
            LIMIT 20
        """)
        status_dist.show(truncate=False)
        t_query_status = time.perf_counter() - t_query0

        # ===== ANÁLISE 3: BANDWIDTH POR URL =====
        print("\n📊 TOP URLs POR BANDWIDTH (MB):")
        print("-" * 80)
        t_query0 = time.perf_counter()
        bandwidth = spark.sql("""
            SELECT url,
                   ROUND(SUM(size) / 1024.0 / 1024.0, 4) AS bandwidth_mb,
                   SUM(size) AS bytes
            FROM logs
            WHERE size IS NOT NULL AND url IS NOT NULL AND url != ''
            GROUP BY url
            ORDER BY bandwidth_mb DESC
            LIMIT 10
        """)
        bandwidth.show(truncate=False)
        t_query_bandwidth = time.perf_counter() - t_query0

        # ===== ANÁLISE 4: ACESSOS POR HORA =====
        print("\n📊 DISTRIBUIÇÃO DE ACESSOS POR HORA:")
        print("-" * 80)
        accesses_per_hour = spark.sql("""
            SELECT HOUR(timestamp_dt) as hour, COUNT(*) as access_count
            FROM logs
            WHERE timestamp_dt IS NOT NULL
            GROUP BY hour
            ORDER BY hour
        """)
        accesses_per_hour.show(24)
        t_query_accesses = time.perf_counter() - t_query0

        # ===== ANÁLISE 5: IPs ÚNICOS POR HORA =====
        print("\n📊 IPs ÚNICOS POR HORA:")
        print("-" * 80)
        unique_ips_per_hour = spark.sql("""
            SELECT HOUR(timestamp_dt) as hour, COUNT(DISTINCT ip) as unique_ips
            FROM logs
            WHERE timestamp_dt IS NOT NULL AND ip IS NOT NULL
            GROUP BY hour
            ORDER BY hour
        """)
        unique_ips_per_hour.show(24)
        t_query_unique_ips = time.perf_counter() - t_query0

        # ===== ANÁLISE 6: TAXA DE ERROS =====
        print("\n📊 TAXA DE ERROS (4xx e 5xx):")
        print("-" * 80)
        error_rate = spark.sql("""
            SELECT 
                CASE 
                    WHEN status >= 400 AND status < 500 THEN '4xx Client Error'
                    WHEN status >= 500 THEN '5xx Server Error'
                    ELSE '2xx/3xx Success'
                END as status_category,
                COUNT(*) as count,
                ROUND(COUNT(*) * 100.0 / (SELECT COUNT(*) FROM logs WHERE status IS NOT NULL), 2) as percentage
            FROM logs
            WHERE status IS NOT NULL
            GROUP BY status_category
            ORDER BY count DESC
        """)
        error_rate.show(truncate=False)
        t_query_error_rate = time.perf_counter() - t_query0
        # grava timings (agregados)
        try:
            total = t_spark_start + t_read + t_transform + t_query_top_urls + t_query_status + t_query_bandwidth + t_query_accesses + t_query_unique_ips + t_query_error_rate
            append_timings(Path(__file__).name, [
                ("spark_startup", t_spark_start),
                ("read", t_read),
                ("transform", t_transform),
                ("query_top_urls", t_query_top_urls),
                ("query_status", t_query_status),
                ("query_bandwidth", t_query_bandwidth),
                ("query_accesses", t_query_accesses),
                ("query_unique_ips", t_query_unique_ips),
                ("query_error_rate", t_query_error_rate),
                ("total_approx", total)
            ])
        except Exception as e:
            print(f"⚠️ Erro ao salvar timings: {e}")

    finally:
        spark.stop()


def _create_sample_log(path: str):
    """Cria um pequeno arquivo de log no formato Apache para testes locais."""
    sample_lines = [
        '127.0.0.1 - - [10/Oct/2020:13:55:36 -0700] "GET /index.html HTTP/1.1" 200 1024',
        '192.168.0.1 - - [10/Oct/2020:14:01:10 -0700] "POST /submit HTTP/1.1" 302 512',
        '10.0.0.5 - - [10/Oct/2020:14:15:03 -0700] "GET /about HTTP/1.1" 200 2048',
        '10.0.0.6 - - [10/Oct/2020:15:00:00 -0700] "GET /contact HTTP/1.1" 404 345',
        '203.0.113.10 - - [10/Oct/2020:15:30:22 -0700] "GET /index.html HTTP/1.1" 200 1024',
        '198.51.100.7 - - [10/Oct/2020:16:00:00 -0700] "GET /bigfile.zip HTTP/1.1" 200 10485760',
        '198.51.100.8 - - [10/Oct/2020:16:05:00 -0700] "GET /bigfile.zip HTTP/1.1" 500 0',
        '192.0.2.1 - - [10/Oct/2020:17:20:10 -0700] "GET /api/data HTTP/1.1" 200 4096',
        '127.0.0.1 - - [10/Oct/2020:17:45:00 -0700] "GET /index.html HTTP/1.1" 200 1024',
        '203.0.113.11 - - [10/Oct/2020:18:00:00 -0700] "GET /docs/manual.pdf HTTP/1.1" 200 204800'
    ]
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w') as f:
        for l in sample_lines:
            f.write(l + '\n')


def main():
    parser = argparse.ArgumentParser(description='Análise de logs com PySpark')
    parser.add_argument('--log-file', '-l', help='Caminho para o arquivo de log', default=None)
    args = parser.parse_args()

    if args.log_file is None:
        default_path = os.path.join(os.path.dirname(__file__), 'sample_access.log')
        if not os.path.exists(default_path):
            print(f'Nenhum arquivo fornecido — criando log de exemplo em {default_path}')
            _create_sample_log(default_path)
        log_file = default_path
    else:
        log_file = args.log_file

    if not os.path.exists(log_file):
        print(f'Arquivo de log não encontrado: {log_file}')
        return

    analyze_logs_spark(log_file)


if __name__ == '__main__':
    main()
