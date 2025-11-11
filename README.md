# Atividade Prática MapReduce - Big Data e Cloud Computing

**Aluno:** Valmir Carlos Cerutti Neto
**Matrícula:** 202303220006
**Data:** 10/11/2025

## Resumo Executivo
Este repositório contém a implementação de exercícios práticos que exploram conceitos
de MapReduce e processamento em lote, tanto em Python puro (map/reduce simulados)
quanto usando PySpark (RDDs, DataFrame API e Spark SQL). Os exercícios cobrem:

- Contagem de palavras (WordCount) — implementação didática MapReduce e PySpark
- Análise de logs de servidor — parse e estatísticas de acesso
- Análise de sentimentos em reviews — simples approach por palavras-chaves
- Agregação de vendas a partir de CSV — estatísticas por produto, categoria, região
- Implementações PySpark para cenários de wordcount, logs e vendas

O objetivo foi praticar transformação, agregação, janelas (windows) e análises temporais,
além de levantar e documentar desafios práticos (ex.: configuração do Java para PySpark).

## Exercícios Implementados
- [x] Exercício 1: WordCount (Python puro)
- [x] Exercício 2: Log Analysis (Python puro)
- [x] Exercício 3: Sentiment Analysis (Python puro)
- [x] Exercício 4: Sales Aggregation (Python puro)
- [x] Exercício 5.1: WordCount (PySpark - RDD / DataFrame / SQL)
- [x] Exercício 5.2: Log Analysis (PySpark)
- [x] Exercício 5.3: Sales Analysis (PySpark)

## Como Executar

### Pré-requisitos
- Python 3.8+ (testado com Python 3.9)
- Java JDK 11/17 (PySpark precisa de Java)
- Instalar dependências Python:

```bash
python3 -m pip install -r requirements.txt
```

Nota (macOS): se receber erro do tipo "Java gateway process exited" ou "/usr/local/opt/openjdk@17/bin/java: No such file or directory",
instale o OpenJDK e configure o `JAVA_HOME` no seu `~/.zshrc`:

```bash
# Instalar via Homebrew
brew install openjdk@17

# Adicionar ao zshrc (exemplo para Homebrew)
echo 'export PATH="/usr/local/opt/openjdk@17/bin:$PATH"' >> ~/.zshrc
echo 'export JAVA_HOME="/usr/local/opt/openjdk@17"' >> ~/.zshrc
source ~/.zshrc
```

Se preferir, use o Docker / Docker Compose presente no repositório (ver `docker-compose.yml`) para criar um ambiente pré-configurado.

### Executando cada exercício

Exercício 1 — WordCount (Python puro)

```bash
python3 exercicio1/ex1_wordcount.py
# Saída: exercicio1/results.txt
```

Exercício 2 — Log Analysis (Python puro)

```bash
python3 exercicio2/ex2_log_analysis.py
# Saída: exercicio2/results.txt (usa exercicio2/logs/access.log)
```

Exercício 3 — Sentiment Analysis (Python puro)

```bash
python3 exercicio3/ex3_sentiment_analysis.py
# Saída: exercicio3/results.txt (usa exercicio3/reviews.csv)
```

Exercício 4 — Sales Aggregation (Python puro)

```bash
python3 exercicio4/ex4_sales_aggregation.py
# Saída: exercicio4/results.txt (usa exercicio4/transactions.csv)
```

Exercício 5.1 — WordCount com PySpark

```bash
docker-compose up -d
#É necessário rodar no docker para que utilize corretamente as dependências JAVA e SPARK
# Gera test_input.txt automaticamente e executa 3 abordagens (RDD, DataFrame, SQL)
# Saídas: output_rdd/, output_dataframe/, prints no terminal
```


Exercício 5.2 — Análise de Logs com PySpark

```bash
docker-compose up -d
#É necessário rodar no docker para que utilize corretamente as dependências JAVA e SPARK
# Se não fornecer --log-file, o script cria exercicio5/sample_access.log
# Saídas: prints com as análises (top URLs, status, bandwidth, etc.)
```

Exercício 5.3 — Análise de Vendas com PySpark

```bash
docker-compose up -d
#É necessário rodar no docker para que utilize corretamente as dependências JAVA e SPARK
# Se não fornecer --sales-file, o script cria exercicio5/sample_sales.csv
# Saídas: prints com análises (top produtos, receita por categoria, cohort por hora, etc.)
```

### Observações de execução
- Scripts PySpark podem demorar mais na primeira execução (inicialização do JVM).
- Para análise em datasets maiores, ajuste as configurações de Spark (memória/partições).

## Resultados e Análises (sumário)

- Exercício 1: `exercicio1/results.txt` contém top palavras e estatísticas básicas.
- Exercício 2: `exercicio2/results.txt` contém top URLs, distribuição de status, top IPs e histograma por hora.
- Exercício 3: `exercicio3/results.txt` contém distribuição de sentimentos, análise por produto, top palavras por sentimento e concordância entre rating e sentimento.
- Exercício 4: `exercicio4/results.txt` contém agregações por produto, categoria, região e análises temporais.
- Exercício 5.x (PySpark): scripts imprimem tabelas com resultados e criam artefatos (parquet/dirs) quando aplicável. Exemplos:
  - `exercicio5/output_dataframe/` (parquet) do wordcount DataFrame.
  - `exercicio5/sample_access.log` e `exercicio5/sample_sales.csv` são gerados como datasets de exemplo quando nenhum arquivo é passado.

## Desafios Encontrados

- Configuração do ambiente PySpark em macOS: o PySpark depende do Java e, em sistemas com múltiplas versões de Java, é comum precisar apontar `JAVA_HOME` para a instalação correta. Solução: Utilizar o Docker, gerando um conteiner e rodando os códigos que utilizam Spark por lá.
- Parsing de logs: formatos de log podem variar (timezone, campos faltando). Os scripts foram implementados com regex/try-except e ignoram linhas malformadas para robustez.

## Boas práticas e próximos passos

- Adicionar testes unitários automáticos para as funções Map/Reduce (ex.: `map_function`, `reduce_function`).
- Criar notebooks para visualização (pandas / matplotlib) dos resultados gerados pelo Spark.
- Automatizar execução com Docker Compose para garantir reprodutibilidade do ambiente.

## Referências

- Documentação PySpark: https://spark.apache.org/docs/latest/api/python/
- Formato de logs Apache/Combined: https://httpd.apache.org/docs/2.4/logs.html
- MapReduce concept: Dean & Ghemawat (Google MapReduce paper)