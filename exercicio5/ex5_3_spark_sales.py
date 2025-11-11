"""
Exercício 5.3: Análise de Vendas com PySpark
Arquivo: ex5_3_spark_sales.py

Descrição:
 - Lê um CSV de vendas com schema pré-definido
 - Executa várias análises (top produtos por receita, receita por categoria,
   performance de vendedores, vendas por região, vendas por mês, top produtos
   por categoria usando Window functions e cohort por hora do dia)

Uso:
  python ex5_3_spark_sales.py --sales-file path/to/sales.csv
Se nenhum arquivo for informado, o script cria `sample_sales.csv` em `exercicio5/`
com dados de exemplo e executa a análise sobre ele.

Requisitos:
  - PySpark instalado no ambiente Python

"""
import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum as spark_sum, count, avg, round as spark_round,
    month, year, hour, desc, dense_rank
)
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType, TimestampType
)
import time
from pathlib import Path
import sys
import os
# make repo root importable when running from a subfolder inside the container
repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)
from scripts.timing_utils import append_timings


def sales_analysis_spark(sales_file: str):
    """
    Análise completa de vendas usando PySpark

    Entrada:
      sales_file: caminho para CSV com colunas conforme schema
    Saída: prints das análises via DataFrame.show()
    """
    t0 = time.perf_counter()
    spark = SparkSession.builder \
        .appName("Sales Analysis") \
        .config("spark.driver.memory", "4g") \
        .master("local[*]") \
        .getOrCreate()
    t_spark_start = time.perf_counter() - t0

    try:
        # Define schema
        schema = StructType([
            StructField("transaction_id", StringType(), True),
            StructField("product_id", StringType(), True),
            StructField("product_name", StringType(), True),
            StructField("category", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("price", DoubleType(), True),
            StructField("seller_id", StringType(), True),
            StructField("region", StringType(), True),
            StructField("timestamp", TimestampType(), True)
        ])

        # Lê dados (assumindo CSV com header)
        t_read0 = time.perf_counter()
        sales_df = spark.read \
            .option("header", "true") \
            .option("timestampFormat", "yyyy-MM-dd HH:mm:ss") \
            .schema(schema) \
            .csv(sales_file)
        # força leitura/parsing
        _ = sales_df.count()
        t_read = time.perf_counter() - t_read0

        # Adiciona coluna de valor total
        t_transform0 = time.perf_counter()
        sales_df = sales_df.withColumn(
            "total_value",
            col("quantity") * col("price")
        )
        _ = sales_df.count()
        t_transform = time.perf_counter() - t_transform0

        sales_df.createOrReplaceTempView("sales")

        # ===== ANÁLISE 1: RECEITA POR PRODUTO =====
        print("\n💰 TOP 10 PRODUTOS POR RECEITA:")
        print("-" * 80)
        top_products = spark.sql("""
            SELECT product_id, product_name,
                   SUM(total_value) as total_revenue,
                   SUM(quantity) as total_quantity_sold,
                   COUNT(*) as transactions
            FROM sales
            GROUP BY product_id, product_name
            ORDER BY total_revenue DESC
            LIMIT 10
        """)
        top_products.show(truncate=False)

        # ===== ANÁLISE 2: RECEITA POR CATEGORIA =====
        print("\n📊 RECEITA POR CATEGORIA:")
        print("-" * 80)
        revenue_by_category = spark.sql("""
            SELECT category,
                   ROUND(SUM(total_value), 2) as total_revenue,
                   SUM(quantity) as total_quantity
            FROM sales
            GROUP BY category
            ORDER BY total_revenue DESC
        """)
        revenue_by_category.show(truncate=False)

        # ===== ANÁLISE 3: PERFORMANCE DE VENDEDORES =====
        print("\n🏆 TOP 10 VENDEDORES:")
        print("-" * 80)
        seller_performance = spark.sql("""
            SELECT 
                seller_id,
                COUNT(*) as total_sales,
                SUM(quantity) as total_items_sold,
                ROUND(SUM(total_value), 2) as total_revenue,
                ROUND(AVG(total_value), 2) as avg_sale_value
            FROM sales
            GROUP BY seller_id
            ORDER BY total_revenue DESC
            LIMIT 10
        """)
        seller_performance.show(truncate=False)

        # ===== ANÁLISE 4: VENDAS POR REGIÃO =====
        print("\n🗺️ VENDAS POR REGIÃO:")
        print("-" * 80)
        sales_by_region = spark.sql("""
            SELECT region,
                   ROUND(SUM(total_value), 2) as total_revenue,
                   COUNT(*) as transactions,
                   SUM(quantity) as total_items
            FROM sales
            GROUP BY region
            ORDER BY total_revenue DESC
        """)
        sales_by_region.show(truncate=False)

        # ===== ANÁLISE 5: ANÁLISE TEMPORAL (VENDAS POR MÊS) =====
        print("\n📅 VENDAS POR MÊS:")
        print("-" * 80)
        sales_by_month = spark.sql("""
            SELECT YEAR(timestamp) as year, MONTH(timestamp) as month,
                   ROUND(SUM(total_value), 2) as total_revenue,
                   SUM(quantity) as total_items
            FROM sales
            WHERE timestamp IS NOT NULL
            GROUP BY YEAR(timestamp), MONTH(timestamp)
            ORDER BY year, month
        """)
        sales_by_month.show(truncate=False)

        # ===== ANÁLISE 6: PRODUTOS MAIS VENDIDOS POR CATEGORIA (TOP 3) =====
        print("\n🥇 TOP 3 PRODUTOS POR CATEGORIA:")
        print("-" * 80)
        # Primeiro agregamos por produto
        product_agg = spark.sql("""
            SELECT product_id, product_name, category,
                   SUM(quantity) as total_qty,
                   ROUND(SUM(total_value), 2) as total_revenue
            FROM sales
            GROUP BY product_id, product_name, category
        """)
        t_query0 = time.perf_counter()
        window_spec = Window.partitionBy('category').orderBy(desc('total_revenue'))
        top_by_category = product_agg.withColumn('rank', dense_rank().over(window_spec)) \
            .filter(col('rank') <= 3) \
            .orderBy('category', 'rank')
        top_by_category.show(truncate=False)
        t_query_top_by_category = time.perf_counter() - t_query0

        # ===== ANÁLISE 7: COHORT ANALYSIS (Vendas por Hora do Dia) =====
        print("\n👥 COHORT ANALYSIS (Vendas por Hora do Dia):")
        print("-" * 80)
        cohort_by_hour = spark.sql("""
            SELECT HOUR(timestamp) as hour_of_day,
                   COUNT(*) as transactions,
                   SUM(quantity) as total_items,
                   ROUND(SUM(total_value), 2) as total_revenue
            FROM sales
            WHERE timestamp IS NOT NULL
            GROUP BY HOUR(timestamp)
            ORDER BY hour_of_day
        """)
        cohort_by_hour.show(24, truncate=False)
        t_query_cohort = time.perf_counter() - t_query0
        # gravar timings
        try:
            total = t_spark_start + t_read + t_transform + t_query_top_by_category + t_query_cohort
            append_timings(Path(__file__).name, [
                ("spark_startup", t_spark_start),
                ("read", t_read),
                ("transform", t_transform),
                ("query_top_by_category", t_query_top_by_category),
                ("query_cohort", t_query_cohort),
                ("total_approx", total)
            ])
        except Exception as e:
            print(f"⚠️ Erro ao salvar timings: {e}")

    finally:
        spark.stop()


def _create_sample_sales(path: str):
    """Cria um CSV de vendas de exemplo para testes locais."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    header = 'transaction_id,product_id,product_name,category,quantity,price,seller_id,region,timestamp\n'
    rows = [
        't1,p1,Caneta,Escritorio,10,1.5,s1,Sul,2020-10-10 09:15:00',
        't2,p2,Caderno,Escritorio,5,4.0,s2,Norte,2020-10-10 10:00:00',
        't3,p3,Monitor,Eletronicos,1,199.99,s3,Sudeste,2020-11-05 14:30:00',
        't4,p1,Caneta,Escritorio,20,1.5,s1,Sul,2020-11-05 15:00:00',
        't5,p4,Teclado,Eletronicos,2,49.9,s4,Sul,2020-12-01 11:00:00',
        't6,p2,Caderno,Escritorio,7,4.0,s2,Norte,2021-01-02 08:00:00',
        't7,p5,Cadeira,Moveis,1,129.99,s5,Sudeste,2021-01-15 17:20:00',
        't8,p6,Mouse,Eletronicos,3,19.99,s3,Sudeste,2021-02-02 13:10:00',
        't9,p3,Monitor,Eletronicos,2,199.99,s3,Sudeste,2021-02-10 16:45:00',
        't10,p1,Caneta,Escritorio,50,1.5,s6,Centro-Oeste,2021-03-03 09:00:00'
    ]
    with open(path, 'w') as f:
        f.write(header)
        for r in rows:
            f.write(r + '\n')


def main():
    parser = argparse.ArgumentParser(description='Análise de vendas com PySpark')
    parser.add_argument('--sales-file', '-s', help='Caminho para o CSV de vendas', default=None)
    args = parser.parse_args()

    if args.sales_file is None:
        default_path = os.path.join(os.path.dirname(__file__), 'sample_sales.csv')
        if not os.path.exists(default_path):
            print(f'Nenhum arquivo fornecido — criando dataset de exemplo em {default_path}')
            _create_sample_sales(default_path)
        sales_file = default_path
    else:
        sales_file = args.sales_file

    if not os.path.exists(sales_file):
        print(f'Arquivo de vendas não encontrado: {sales_file}')
        return

    sales_analysis_spark(sales_file)


if __name__ == '__main__':
    main()
