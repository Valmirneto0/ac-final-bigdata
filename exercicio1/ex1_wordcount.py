"""
Exercício 1: WordCount com MapReduce
Arquivo: ex1_wordcount.py
"""

from typing import List, Tuple, Dict
from collections import defaultdict
from pathlib import Path
import re
import time
import sys
import os
# make repo root importable when script is executed from its folder (e.g., in Docker)
repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)
from scripts.timing_utils import append_timings

def map_function(document: str) -> List[Tuple[str, int]]:
    """
    Fase MAP: Transforma cada documento em pares (palavra, 1)

    Args:
        document: String contendo o texto do documento

    Returns:
        Lista de tuplas (palavra, 1)

    Exemplo:
        >>> map_function("Big Data is Big")
        [('big', 1), ('data', 1), ('is', 1), ('big', 1)]
    """
    # 1. Remova pontuação
    document = re.sub(r'[^\w\s]', '', document)
    # 2. Converta para minúsculas
    document = document.lower()
    # 3. Divida em palavras
    words = document.split()
    # 4. Retorne lista de pares (palavra, 1)
    return [(word, 1) for word in words]



def shuffle_and_sort(mapped_values: List[Tuple[str, int]]) -> Dict[str, List[int]]:
    """
    Fase SHUFFLE: Agrupa todos os valores pela chave

    Args:
        mapped_values: Lista de pares (chave, valor)

    Returns:
        Dicionário onde cada chave mapeia para lista de valores

    Exemplo:
        >>> shuffle_and_sort([('big', 1), ('data', 1), ('big', 1)])
        {'big': [1, 1], 'data': [1]}
    """
    # Agrupa valores por chave
    grouped_values = defaultdict(list)
    # Adiciona cada valor à lista correspondente à sua chave
    for key, value in mapped_values:
        grouped_values[key].append(value)
    # Retorna como dicionário normal
    return dict(grouped_values)


def reduce_function(key: str, values: List[int]) -> Tuple[str, int]:
    """
    Fase REDUCE: Agrega valores para cada chave

    Args:
        key: A palavra
        values: Lista de contagens

    Returns:
        Tupla (palavra, contagem_total)

    Exemplo:
        >>> reduce_function('big', [1, 1, 1])
        ('big', 3)
    """
    # Soma todos os valores para obter a contagem total
    total_count = sum(values)
    # Retorna a tupla (chave, contagem_total)
    return (key, total_count)


def mapreduce(documents: List[str]) -> List[Tuple[str, int]]:
    """
    Orquestra o processo MapReduce completo

    Args:
        documents: Lista de strings (documentos)

    Returns:
        Lista de tuplas (palavra, contagem) ordenada por frequência
    """
    # Fase MAP
    mapped_values = []
    for document in documents:
        # Adiciona os resultados do map_function à lista de valores mapeados
        mapped_values.extend(map_function(document))

    # Fase SHUFFLE
    grouped_values = shuffle_and_sort(mapped_values)

    # Fase REDUCE
    reduced_values = []
    # Aplica a reduce_function para cada chave e seus valores agrupados
    for key, values in grouped_values.items():
        reduced_values.append(reduce_function(key, values))

    # Ordenar por contagem decrescente
    reduced_values.sort(key=lambda x: x[1], reverse=True)

    return reduced_values


# ==================== TESTE ====================
if __name__ == "__main__":
    # Dataset de teste
    base_dir = Path(__file__).resolve().parent
    input_file = base_dir / "test_input.txt"
    output_file = base_dir / "results.txt"

    print("=" * 60)
    print("EXERCÍCIO 1: WORDCOUNT COM MAPREDUCE")
    print("=" * 60)

    # Lê o conteúdo do arquivo de entrada
    try:
        t_read0 = time.perf_counter()
        with open(input_file, "r", encoding="utf-8") as f:
            # Divide o texto em linhas (cada linha é um “documento”)
            documents = [linha.strip() for linha in f.readlines() if linha.strip()]
        t_read = time.perf_counter() - t_read0
    except FileNotFoundError:
        print(f"❌ Erro: o arquivo '{input_file}' não foi encontrado.")
        exit(1)

    # 2️⃣ Executa o MapReduce
    t_proc0 = time.perf_counter()
    results = mapreduce(documents)
    t_proc = time.perf_counter() - t_proc0

    # Gera a saída formatada
    output_lines = []
    output_lines.append("=" * 60)
    output_lines.append("EXERCÍCIO 1: WORDCOUNT COM MAPREDUCE")
    output_lines.append("=" * 60)
    output_lines.append("")
    output_lines.append(f"Total de palavras únicas: {len(results)}")
    output_lines.append("")
    output_lines.append("Top 15 palavras mais frequentes:")
    output_lines.append("-" * 60)

    for i, (word, count) in enumerate(results[:15], 1):
        output_lines.append(f"{i:2d}. {word:20s}: {count:3d}")

    # Escreve no arquivo de saída
    t_write0 = time.perf_counter()
    with open(output_file, "w", encoding="utf-8") as f:
        f.write("\n".join(output_lines))
    t_write = time.perf_counter() - t_write0

    total = t_read + t_proc + t_write
    try:
        append_timings(Path(__file__).name, [("read", t_read), ("process", t_proc), ("write", t_write), ("total", total)])
    except Exception as e:
        print(f"⚠️ Erro ao salvar timings: {e}")

    # Mensagem no terminal
    print(f"✅ Resultados salvos em '{output_file}'.")