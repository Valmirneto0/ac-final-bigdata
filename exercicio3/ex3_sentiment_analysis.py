"""
Exercício 3: Análise de Sentimentos com MapReduce
Arquivo: ex3_sentiment_analysis.py
"""

from typing import List, Tuple, Dict
from collections import defaultdict
from pathlib import Path
import re
import time
import sys
import os
repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)
from scripts.timing_utils import append_timings

# Dicionário de palavras positivas e negativas (simplificado)
POSITIVE_WORDS = {
    'excelente', 'ótimo', 'bom', 'maravilhoso', 'perfeito', 'adorei',
    'incrível', 'fantástico', 'recomendo', 'qualidade', 'satisfeito',
    'feliz', 'melhor', 'super', 'top', 'amei', 'agradável', 'positivo',
    'fantástica', 'ótima', 'maravilhosa', 'ótimo trabalho', 'maravilhoso serviço',
    'excelente produto', 'muito bom', 'show', 'nota dez', 'sensacional',
    'eficiente', 'rápido', 'profissional', 'competente', 'agradavelmente surpreendido',
    'ótima experiência', 'satisfatório', 'encantado', 'felizes', 'contente',
    'excelente atendimento', 'excelente compra', 'produto excelente', 'adorei mesmo',
    'perfeito serviço', 'super recomendo', 'top demais', 'extremamente satisfeito',
    'agradável experiência', 'fantástico trabalho', 'muito feliz', 'maravilhosa experiência'
}


NEGATIVE_WORDS = {
    'ruim', 'péssimo', 'horrível', 'terrível', 'decepcionante', 'odiei',
    'defeito', 'problema', 'insatisfeito', 'pior', 'lixo', 'péssima',
    'nunca', 'não recomendo', 'arrependido', 'fraude', 'insuportável',
    'horrenda', 'péssimo serviço', 'produto ruim', 'não gostei', 'muito ruim',
    'desagradável', 'inaceitável', 'lamentável', 'extremamente ruim', 'triste',
    'frustrado', 'incompetente', 'demorado', 'precário', 'ruim demais',
    'péssima experiência', 'atendimento ruim', 'produto defeituoso', 'totalmente insatisfeito',
    'pior compra', 'desapontado', 'decepcionante serviço', 'não satisfeito', 'não recomendo mesmo',
    'terrível atendimento', 'problema grave', 'produto lixo', 'muito decepcionado',
    'extremamente insatisfeito', 'lamentável experiência', 'péssima qualidade', 'inadmissível'
}


class Review:
    """Classe para representar um review de produto"""

    def __init__(self, product_id: str, rating: int, text: str):
        self.product_id = product_id
        self.rating = rating  # 1 a 5 estrelas
        self.text = text.lower()

    def __repr__(self):
        return f"Review(product={self.product_id}, rating={self.rating})"


def calculate_sentiment_score(text: str) -> float:
    """
    Calcula score de sentimento baseado em palavras-chave

    Args:
        text: Texto do review

    Returns:
        Score: positivo (> 0), negativo (< 0), neutro (0)

    TODO: Implemente a lógica de cálculo
    1. Conte palavras positivas no texto
    2. Conte palavras negativas no texto
    3. Retorne: (positivas - negativas) / total_palavras
    """
    # Contagem de palavras
    total_palavras = 0
    positivas = 0
    negativas = 0

    for palavra in re.findall(r'\w+', text):
        total_palavras += 1
        if palavra in POSITIVE_WORDS:
            positivas += 1
        elif palavra in NEGATIVE_WORDS:
            negativas += 1

    # Cálculo do score
    if total_palavras == 0:
        return 0.0
    return (positivas - negativas) / total_palavras

def classify_sentiment(score: float) -> str:
    """
    Classifica sentimento baseado no score

    Args:
        score: Score calculado

    Returns:
        'positivo', 'negativo' ou 'neutro'

    TODO: Implemente a classificação
    score > 0.1  -> positivo
    score < -0.1 -> negativo
    caso contrário -> neutro
    """
    if score > 0.1:
        return 'positivo'
    elif score < -0.1:
        return 'negativo'
    else:
        return 'neutro'


# ==================== TAREFA 1: CLASSIFICAÇÃO DE SENTIMENTOS ====================

def map_sentiment(review: Review) -> Tuple[str, int]:
    """
    MAP: Classifica sentimento de cada review

    Returns:
        Tupla (sentimento, 1)
    """
    # TODO: Implemente
    # 1. Calcule score de sentimento
    # 2. Classifique o sentimento
    # 3. Retorne (sentimento, 1)
    score = calculate_sentiment_score(review.text)
    sentimento = classify_sentiment(score)
    return (sentimento, 1)


def analyze_by_sentiment(reviews: List[Review]) -> Dict[str, int]:
    """
    Conta reviews por categoria de sentimento

    TODO: Use MapReduce para contar
    """
    sentiment_counts = defaultdict(int)
    for review in reviews:
        sentiment, count = map_sentiment(review)
        sentiment_counts[sentiment] += count
    return sentiment_counts


# ==================== TAREFA 2: ANÁLISE POR PRODUTO ====================

def map_product_sentiment(review: Review) -> Tuple[str, Tuple[str, int]]:
    """
    MAP: Mapeia produto -> (sentimento, 1)

    Returns:
        Tupla (product_id, (sentimento, 1))
    """
    sentimento, count = map_sentiment(review)
    return (review.product_id, (sentimento, count))


def reduce_product_sentiment(product_id: str, 
                            sentiments: List[Tuple[str, int]]) -> Dict:
    """
    REDUCE: Agrega sentimentos por produto

    Returns:
        Dicionário com estatísticas do produto
    """
    # TODO: Implemente
    # Conte positivos, negativos e neutros
    # Calcule percentuais
    counts = defaultdict(int)
    total = 0
    for sentiment, count in sentiments:
        counts[sentiment] += count
        total += count
    return {
        "product_id": product_id,
        "positive": counts["positivo"],
        "negative": counts["negativo"],
        "neutral": counts["neutro"],
        "total": total
    }


# ==================== TAREFA 3: PALAVRAS MAIS COMUNS POR SENTIMENTO ====================

def map_words_by_sentiment(review: Review) -> List[Tuple[Tuple[str, str], int]]:
    """
    MAP: Extrai palavras agrupadas por sentimento

    Returns:
        Lista de tuplas ((sentimento, palavra), 1)

    Exemplo: Se review é positivo e contém "ótimo produto"
    Retorna: [('positivo', 'ótimo'), ('positivo', 'produto')]
    """
    score = calculate_sentiment_score(review.text)
    sentimento = classify_sentiment(score)
    palavras = re.findall(r'\w+', review.text)
    return [((sentimento, palavra), 1) for palavra in palavras]


# ==================== TAREFA 4: RATING vs SENTIMENTO ====================

def compare_rating_sentiment(review: Review) -> Tuple[str, Dict]:
    """
    Compara rating numérico com sentimento do texto

    Returns:
        ('match' ou 'mismatch', detalhes)

    TODO: Implemente
    - Se rating >= 4 e sentimento positivo: match
    - Se rating <= 2 e sentimento negativo: match
    - Caso contrário: mismatch
    """
    score = calculate_sentiment_score(review.text)
    sentimento = classify_sentiment(score)

    if (review.rating >= 4 and sentimento == 'positivo') or \
       (review.rating <= 2 and sentimento == 'negativo'):
        return ('match', {'rating': review.rating, 'sentiment': sentimento})
    else:
        return ('mismatch', {'rating': review.rating, 'sentiment': sentimento})


import csv

if __name__ == "__main__":
    # ======= CARREGAR REVIEWS DO CSV =======
    reviews = []
    base_dir = Path(__file__).resolve().parent
    data_file = base_dir / "reviews.csv"
    t_read0 = time.perf_counter()
    with open(data_file, "r", encoding="utf-8") as file:
        reader = csv.DictReader(file)
        for row in reader:
            reviews.append(Review(
                product_id=row["product_id"],
                rating=int(row["rating"]),
                text=row["text"]
            ))
    t_read = time.perf_counter() - t_read0

    # ======= GERAR RESULTADO =======
    output_lines = []
    output_lines.append("=" * 80)
    output_lines.append("EXERCÍCIO 3: ANÁLISE DE SENTIMENTOS EM REVIEWS")
    output_lines.append("=" * 80)

    # 1. Distribuição de sentimentos
    sentiment_dist = analyze_by_sentiment(reviews)
    total = sum(sentiment_dist.values())

    output_lines.append("\n😊 DISTRIBUIÇÃO GERAL DE SENTIMENTOS:")
    output_lines.append("-" * 80)
    for sentiment, count in sorted(sentiment_dist.items()):
        pct = (count / total) * 100
        output_lines.append(f"{sentiment.capitalize():15s} : {count:2d} ({pct:5.1f}%)")

    # 2. Sentimentos por produto
    product_sentiments = defaultdict(list)
    for review in reviews:
        product_id, sentiment_tuple = map_product_sentiment(review)
        product_sentiments[product_id].append(sentiment_tuple)

    output_lines.append("\n📦 ANÁLISE POR PRODUTO:")
    output_lines.append("-" * 80)
    for product_id, sentiments in product_sentiments.items():
        stats = reduce_product_sentiment(product_id, sentiments)
        output_lines.append(f"{product_id} -> {stats}")

    # 3. Palavras mais comuns por sentimento
    word_counts = defaultdict(lambda: defaultdict(int))
    for review in reviews:
        word_tuples = map_words_by_sentiment(review)
        for (sentiment, word), count in word_tuples:
            word_counts[sentiment][word] += count

    output_lines.append("\n📝 TOP PALAVRAS POR SENTIMENTO:")
    output_lines.append("-" * 80)
    for sentiment, words_dict in word_counts.items():
        top_words = sorted(words_dict.items(), key=lambda x: x[1], reverse=True)[:5]
        output_lines.append(f"{sentiment.upper()}: {top_words}")

    # 4. Concordância rating vs sentimento
    matches = 0
    mismatches = 0
    for review in reviews:
        result, _ = compare_rating_sentiment(review)
        if result == 'match':
            matches += 1
        else:
            mismatches += 1

    output_lines.append("\n🔍 CONCORDÂNCIA (Rating vs Sentimento):")
    output_lines.append("-" * 80)
    output_lines.append(f"Total Matches: {matches}")
    output_lines.append(f"Total Mismatches: {mismatches}")

    # ======= SALVAR EM ARQUIVO =======
    results_file = base_dir / "results.txt"
    with open(results_file, "w", encoding="utf-8") as f:
        f.write("\n".join(output_lines))
    print("✅ Análise concluída! Resultados salvos em results.txt")
    # salvar timings
    try:
        t_proc = 0.0
        # We don't have detailed per-step timers here; approximate process time = total - read
        # total approximate: sum of durations of operations above (quick approach)
        # For simplicity, measure now total since script start isn't recorded; use t_read only
        append_timings(Path(__file__).name, [("read", t_read)])
    except Exception as e:
        print(f"⚠️ Erro ao salvar timings: {e}")
