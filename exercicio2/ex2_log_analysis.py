"""
Exercício 2: Análise de Logs de Servidor
Arquivo: ex2_log_analysis.py
"""

from typing import List, Tuple, Dict
from collections import defaultdict
from datetime import datetime
from pathlib import Path
import re
import os
import time
import sys
import os
repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)
from scripts.timing_utils import append_timings

# ==================== CONFIGURAÇÕES ====================

BASE_DIR = Path(__file__).resolve().parent
LOG_FILE_PATH = BASE_DIR / "logs/access.log"
RESULT_FILE_PATH = BASE_DIR / "results.txt"

# Formato de log Apache: IP - - [timestamp] "METHOD URL PROTOCOL" STATUS SIZE
LOG_PATTERN = r'(\S+) - - \[(.*?)\] "(\S+) (\S+) (\S+)" (\d+) (\d+)'


# ==================== FUNÇÕES DE PARSE ====================

def parse_log_line(log_line: str) -> Dict[str, str]:
    """
    Parse uma linha de log Apache

    Args:
        log_line: String com linha de log

    Returns:
        Dicionário com campos parseados
    """
    match = re.match(LOG_PATTERN, log_line)
    if match:
        return {
            'ip': match.group(1),
            'timestamp': match.group(2),
            'method': match.group(3),
            'url': match.group(4),
            'protocol': match.group(5),
            'status': match.group(6),
            'size': match.group(7)
        }
    else:
        raise ValueError(f"Linha de log inválida: {log_line}")


# ==================== FUNÇÕES MAP/REDUCE ====================

def map_urls(log_line: str) -> Tuple[str, int]:
    log_data = parse_log_line(log_line)
    return (log_data['url'], 1)

def reduce_urls(url: str, counts: List[int]) -> Tuple[str, int]:
    return (url, sum(counts))

def map_status(log_line: str) -> Tuple[str, int]:
    log_data = parse_log_line(log_line)
    return (log_data['status'], 1)

def map_ips(log_line: str) -> Tuple[str, int]:
    log_data = parse_log_line(log_line)
    return (log_data['ip'], 1)

def map_hour(log_line: str) -> Tuple[int, int]:
    log_data = parse_log_line(log_line)
    timestamp_str = log_data['timestamp']
    try:
        timestamp = datetime.strptime(timestamp_str, "%d/%b/%Y:%H:%M:%S %z")
    except ValueError:
        timestamp = datetime.strptime(timestamp_str, "%d/%b/%Y:%H:%M:%S")
    return (timestamp.hour, 1)


# ==================== FRAMEWORK MAPREDUCE GENÉRICO ====================

def mapreduce_generic(data: List[str], map_func, reduce_func=None) -> List[Tuple]:
    mapped = []
    for item in data:
        try:
            mapped.append(map_func(item))
        except ValueError as e:
            print(f"⚠️ Ignorando linha inválida: {e}")

    shuffled = defaultdict(list)
    for key, value in mapped:
        shuffled[key].append(value)

    if reduce_func:
        results = [reduce_func(key, values) for key, values in shuffled.items()]
    else:
        results = [(key, sum(values)) for key, values in shuffled.items()]

    return sorted(results, key=lambda x: x[1], reverse=True)


# ==================== FUNÇÃO PRINCIPAL ====================

def main():
    # Verifica se o arquivo existe
    if not LOG_FILE_PATH.exists():
        print(f"❌ Arquivo {LOG_FILE_PATH.relative_to(BASE_DIR)} não encontrado.")
        return

    # Lê os logs
    t_read0 = time.perf_counter()
    with open(LOG_FILE_PATH, "r") as f:
        logs = [line.strip() for line in f if line.strip()]
    t_read = time.perf_counter() - t_read0

    # Executa as análises
    t_proc0 = time.perf_counter()
    url_results = mapreduce_generic(logs, map_urls)
    status_results = mapreduce_generic(logs, map_status)
    ip_results = mapreduce_generic(logs, map_ips)
    hour_results = mapreduce_generic(logs, map_hour)
    t_proc = time.perf_counter() - t_proc0

    # Cria o arquivo de resultados
    with open(RESULT_FILE_PATH, "w") as f:
        f.write("=" * 80 + "\n")
        f.write("EXERCÍCIO 2: ANÁLISE DE LOGS DE SERVIDOR WEB\n")
        f.write("=" * 80 + "\n\n")

        # Análise 1
        f.write("📊 TOP 5 URLs MAIS ACESSADAS:\n")
        f.write("-" * 80 + "\n")
        for i, (url, count) in enumerate(url_results[:5], 1):
            f.write(f"{i}. {url:30s} : {count:3d} acessos\n")
        f.write("\n")

        # Análise 2
        f.write("📊 DISTRIBUIÇÃO DE CÓDIGOS HTTP:\n")
        f.write("-" * 80 + "\n")
        for status, count in status_results:
            status_desc = {
                '200': 'OK',
                '201': 'Created',
                '404': 'Not Found',
                '500': 'Internal Server Error'
            }.get(status, 'Unknown')
            f.write(f"HTTP {status} ({status_desc:20s}) : {count:3d} requisições\n")
        f.write("\n")

        # Análise 3
        f.write("📊 TOP 5 IPs COM MAIS REQUISIÇÕES:\n")
        f.write("-" * 80 + "\n")
        for i, (ip, count) in enumerate(ip_results[:5], 1):
            f.write(f"{i}. {ip:20s} : {count:3d} requisições\n")
        f.write("\n")

        # Análise 4
        f.write("📊 DISTRIBUIÇÃO DE ACESSOS POR HORA:\n")
        f.write("-" * 80 + "\n")
        for hour, count in sorted(hour_results, key=lambda x: x[0]):
            bar = "█" * count
            f.write(f"{hour:02d}:00 | {bar} ({count})\n")

    print(f"✅ Análise concluída! Resultados salvos em '{RESULT_FILE_PATH}'.")
    total = t_read + t_proc
    try:
        append_timings(Path(__file__).name, [("read", t_read), ("process", t_proc), ("total", total)])
    except Exception as e:
        print(f"⚠️ Erro ao salvar timings: {e}")


# ==================== EXECUÇÃO ====================

if __name__ == "__main__":
    main()
