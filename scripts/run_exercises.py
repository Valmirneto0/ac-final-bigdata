#!/usr/bin/env python3

import subprocess
import sys
import os


def run_exercise(exercise_path, description):
    print(f"\n{'='*80}")
    print(f"EXECUTANDO: {description}")
    print(f"{'='*80}")
    
    try:
        result = subprocess.run([sys.executable, exercise_path], 
                              capture_output=True, text=True, timeout=300)
        
        if result.returncode == 0:
            print("SUCESSO!")
            print(result.stdout)
        else:
            print("ERRO:")
            print(result.stderr)
            return False
            
    except subprocess.TimeoutExpired:
        print("TIMEOUT: Exercicio demorou mais que 5 minutos")
        return False
    except Exception as e:
        print(f"ERRO: {e}")
        return False
    
    return True

def main():
    print("BIGDATA MAPREDUCE E PYSPARK - EXECUCAO DOS EXERCICIOS")
    print("="*80)
    
    exercises = [
        ("exercicio1/ex1_wordcount.py", "Exercicio 1: WordCount com MapReduce"),
        ("exercicio2/ex2_log_analysis.py", "Exercicio 2: Analise de Logs"),
        ("exercicio3/ex3_sentiment_analysis.py", "Exercicio 3: Analise de Sentimentos"),
        ("exercicio4/ex4_sales_aggregation.py", "Exercicio 4: Agregacao de Vendas"),
        ("exercicio5/ex_5_spark_wordcount.py", "Exercicio 5.1: Spark WordCount"),
        ("exercicio5/ex5_2_spark_logs.py", "Exercicio 5.2: Spark Log Analysis"),
        ("exercicio5/ex5_3_spark_sales.py", "Exercicio 5.3: Spark Sales Analysis")
    ]
    
    success_count = 0
    total_count = len(exercises)
    
    for exercise_path, description in exercises:
        if os.path.exists(exercise_path):
            if run_exercise(exercise_path, description):
                success_count += 1
        else:
            print(f"ARQUIVO NAO ENCONTRADO: {exercise_path}")
    
    print(f"\n{'='*80}")
    print(f"RESULTADO FINAL: {success_count}/{total_count} exercicios executados com sucesso")
    print(f"{'='*80}")
    
    if success_count == total_count:
        print("TODOS OS EXERCICIOS FORAM EXECUTADOS COM SUCESSO!")
        return 0
    else:
        print("ALGUNS EXERCICIOS FALHARAM!")
        return 1

if __name__ == "__main__":
    sys.exit(main())