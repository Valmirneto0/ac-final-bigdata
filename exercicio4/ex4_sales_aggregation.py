"""
Exercício 4: Agregação de Vendas com MapReduce a partir de CSV
Arquivo: ex4_sales_aggregation.py
"""

from typing import List, Tuple, Dict
from collections import defaultdict
from datetime import datetime
from dataclasses import dataclass
from pathlib import Path
import csv
import sys
import time
import sys
import os
repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)
from scripts.timing_utils import append_timings

@dataclass
class Transaction:
    """Representa uma transação de venda"""
    transaction_id: str
    product_id: str
    product_name: str
    category: str
    quantity: int
    price: float
    seller_id: str
    region: str
    timestamp: str  # formato: "2025-01-15 14:30:00"

    @property
    def total_value(self) -> float:
        """Valor total da transação"""
        return self.quantity * self.price

    @property
    def datetime(self) -> datetime:
        """Converte timestamp para datetime"""
        return datetime.strptime(self.timestamp, "%Y-%m-%d %H:%M:%S")


# ==================== TAREFA 1: VENDAS POR PRODUTO ====================

def map_sales_by_product(transaction: Transaction) -> Tuple[str, Tuple[int, float]]:
    return transaction.product_id, (transaction.quantity, transaction.total_value)

def reduce_sales_by_product(product_id: str, values: List[Tuple[int, float]]) -> Tuple[str, Dict]:
    total_quantity = sum(q for q, _ in values)
    total_revenue = sum(v for _, v in values)
    num_transactions = len(values)
    return product_id, {
        'total_revenue': total_revenue,
        'total_quantity': total_quantity,
        'num_transactions': num_transactions
    }

# ==================== TAREFA 2: VENDAS POR CATEGORIA ====================

def map_sales_by_category(transaction: Transaction) -> Tuple[str, Dict]:
    return transaction.category, {
        'revenue': transaction.total_value,
        'quantity': transaction.quantity
    }

def reduce_sales_by_category(category: str, values: List[Dict]) -> Tuple[str, Dict]:
    return category, {
        'total_revenue': sum(v['revenue'] for v in values),
        'total_quantity': sum(v['quantity'] for v in values)
    }

# ==================== TAREFA 3: ANÁLISE REGIONAL ====================

def map_sales_by_region(transaction: Transaction) -> Tuple[str, float]:
    return transaction.region, transaction.total_value

# ==================== TAREFA 4: TOP VENDEDORES ====================

def map_seller_performance(transaction: Transaction) -> Tuple[str, Dict]:
    return transaction.seller_id, {
        'revenue': transaction.total_value,
        'quantity': transaction.quantity,
        'num_sales': 1
    }

def reduce_seller_performance(seller_id: str, performances: List[Dict]) -> Tuple[str, Dict]:
    total_revenue = sum(p['revenue'] for p in performances)
    total_quantity = sum(p['quantity'] for p in performances)
    total_sales = sum(p['num_sales'] for p in performances)
    avg_sale_value = total_revenue / total_sales if total_sales else 0
    return seller_id, {
        'total_revenue': total_revenue,
        'total_quantity': total_quantity,
        'total_sales': total_sales,
        'avg_sale_value': avg_sale_value
    }

# ==================== TAREFA 5: ANÁLISE TEMPORAL ====================

def map_sales_by_hour(transaction: Transaction) -> Tuple[int, float]:
    return transaction.datetime.hour, transaction.total_value

def map_sales_by_weekday(transaction: Transaction) -> Tuple[str, float]:
    weekdays = ["Segunda", "Terça", "Quarta", "Quinta", "Sexta", "Sábado", "Domingo"]
    return weekdays[transaction.datetime.weekday()], transaction.total_value

def map_sales_by_month(transaction: Transaction) -> Tuple[str, float]:
    return transaction.datetime.strftime("%Y-%m"), transaction.total_value

# ==================== FRAMEWORK MAPREDUCE COM COMBINER ====================

def mapreduce_with_combiner(data: List, 
                           map_func, 
                           reduce_func=None,
                           combiner_func=None,
                           sort_key=None) -> List[Tuple]:
    # Fase MAP
    mapped = [map_func(item) for item in data]

    # Fase COMBINER (opcional)
    if combiner_func:
        local_grouped = defaultdict(list)
        for key, value in mapped:
            local_grouped[key].append(value)
        mapped = [combiner_func(key, values) for key, values in local_grouped.items()]

    # Fase SHUFFLE
    shuffled = defaultdict(list)
    for key, value in mapped:
        shuffled[key].append(value)

    # Fase REDUCE
    if reduce_func:
        results = [reduce_func(key, values) for key, values in shuffled.items()]
    else:
        results = [(key, sum(values)) for key, values in shuffled.items()]

    # Ordenação
    if sort_key:
        return sorted(results, key=sort_key, reverse=True)
    return results

# ==================== COMBINER SIMPLES ====================

def combiner_sum(key, values):
    if all(isinstance(v, (int, float)) for v in values):
        return key, sum(values)
    if all(isinstance(v, tuple) for v in values):
        total_quantity = sum(q for q, _ in values)
        total_value = sum(v for _, v in values)
        return key, (total_quantity, total_value)
    if all(isinstance(v, dict) for v in values):
        combined = defaultdict(float)
        for d in values:
            for k, val in d.items():
                if isinstance(val, (int, float)):
                    combined[k] += val
        return key, dict(combined)
    return key, values

# ==================== MAIN ====================

if __name__ == "__main__":
    # Ler CSV
    transactions = []
    base_dir = Path(__file__).resolve().parent
    data_file = base_dir / "transactions.csv"
    t_read0 = time.perf_counter()
    with open(data_file, newline='', encoding='utf-8') as csvfile:
        reader = csv.DictReader(csvfile)
        for row in reader:
            transactions.append(Transaction(
                transaction_id=row['transaction_id'],
                product_id=row['product_id'],
                product_name=row['product_name'],
                category=row['category'],
                quantity=int(row['quantity']),
                price=float(row['price']),
                seller_id=row['seller_id'],
                region=row['region'],
                timestamp=row['timestamp']
            ))
    t_read = time.perf_counter() - t_read0

    # Redirecionar prints para results.txt
    with open("results.txt", "w", encoding='utf-8') as f:
        sys.stdout = f
        
        print("=" * 80)
        print("EXERCÍCIO 4: AGREGAÇÃO DE VENDAS COM MAPREDUCE")
        print("=" * 80)
        print(f"\nTotal de transações: {len(transactions)}")
        print(f"Valor total: R$ {sum(t.total_value for t in transactions):,.2f}")

        # Análise 1: Vendas por produto
        print("\n💰 TOP 5 PRODUTOS POR RECEITA:")
        print("-" * 80)
        product_results = mapreduce_with_combiner(
            transactions, map_sales_by_product, reduce_sales_by_product, combiner_sum,
            sort_key=lambda x: x[1]['total_revenue']
        )
        for pid, data in product_results[:5]:
            print(pid, data)

        # Análise 2: Vendas por categoria
        print("\n📊 VENDAS POR CATEGORIA:")
        print("-" * 80)
        category_results = mapreduce_with_combiner(
            transactions, map_sales_by_category, reduce_sales_by_category, combiner_sum,
            sort_key=lambda x: x[1]['total_revenue']
        )
        for cat, data in category_results:
            print(cat, data)

        # Análise 3: Vendas por região
        print("\n🗺️ VENDAS POR REGIÃO:")
        print("-" * 80)
        region_results = mapreduce_with_combiner(transactions, map_sales_by_region, combiner_func=combiner_sum,
                                                 sort_key=lambda x: x[1])
        for reg, total in region_results:
            print(reg, total)

        # Análise 4: Top vendedores
        print("\n🏆 TOP VENDEDORES:")
        print("-" * 80)
        seller_results = mapreduce_with_combiner(transactions, map_seller_performance, reduce_seller_performance, combiner_sum,
                                                 sort_key=lambda x: x[1]['total_revenue'])
        for sid, data in seller_results:
            print(sid, data)

        # Análise 5: Distribuição temporal
        print("\n⏰ VENDAS POR HORA DO DIA:")
        print("-" * 80)
        hour_results = mapreduce_with_combiner(transactions, map_sales_by_hour, combiner_func=combiner_sum,
                                               sort_key=lambda x: x[0])
        for hour, total in hour_results:
            print(hour, total)

        print("\n📅 VENDAS POR DIA DA SEMANA:")
        print("-" * 80)
        weekday_results = mapreduce_with_combiner(transactions, map_sales_by_weekday, combiner_func=combiner_sum,
                                                  sort_key=lambda x: x[1])
        for day, total in weekday_results:
            print(day, total)
        
        sys.stdout = sys.__stdout__
    # salvar timings
    try:
        # We measured read; approximate processing/write time by subtracting read from elapsed
        total = t_read
        append_timings(Path(__file__).name, [("read", t_read), ("total_approx", total)])
    except Exception as e:
        print(f"⚠️ Erro ao salvar timings: {e}")
