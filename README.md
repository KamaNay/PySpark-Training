# 🚕 Big Data Analytics & ETL: Mobilidade Urbana (NYC Taxi)

## 🎯 Objetivo do Projeto
Este repositório demonstra a construção de um pipeline de dados escalável utilizando o ecossistema **Apache Spark (PySpark)**. O objetivo foi processar, limpar e analisar um volume massivo de registros de corridas de táxi da cidade de Nova York, extraindo métricas financeiras e operacionais para a tomada de decisão.

## 🛠️ Tecnologias e Arquitetura
* **Motor de Processamento:** Apache Spark (PySpark)
* **Linguagem:** Python
* **Armazenamento Otimizado:** Formato Colunar (Parquet)
* **Padrão Arquitetural:** Separação entre a camada de Engenharia (ETL) e a camada Analítica (Business Intelligence).

### Fluxo de Dados
1. **Camada Raw:** Extração de múltiplos arquivos particionados (Janeiro e Fevereiro de 2026) e dicionários de dados em CSV.
2. **Camada de Engenharia (`etl_pipeline.py`):** Script automatizado responsável por empilhar dados (`union`), tratar nulos, criar novas features de tempo (`unix_timestamp`) e enriquecer a base cruzando IDs geográficos com o nome real dos bairros (`join`).
3. **Camada Processed:** Armazenamento do resultado em formato `.parquet` distribuído, gerando uma Tabela Fato limpa e DataMarts pré-agregados.
4. **Camada Analítica (`pyspark_eda.ipynb`):** Consumo dos dados processados via DataFrame API e Spark SQL para geração de insights rápidos e eficientes.

## 📊 Principais Insights e Resultados

O pipeline processou com sucesso **7.124.755 corridas** referentes ao bimestre analisado.

* **Faturamento por Região:** O aeroporto de Newark (EWR) é o ponto de origem mais lucrativo, apresentando um ticket médio isolado de **US$ 102.28**, muito superior à média de polos comerciais como Manhattan (US$ 25.84), que concentra viagens mais curtas.
* **Comportamento de Pagamento:** Passageiros que utilizam Cartão de Crédito tendem a gerar corridas com tickets médios ligeiramente maiores (US$ 29.70) em comparação aos pagamentos em Dinheiro (US$ 23.71).
* **Corridas de Alta Rentabilidade:** Consultas *ad-hoc* utilizando Spark SQL identificaram corridas de longa duração (acima de 45 minutos) partindo de EWR que alcançam picos de faturamento acima de US$ 300 por viagem.

## 🚀 Como Executar o Projeto

1. Clone o repositório:
```bash
git clone [https://github.com/SEU-USUARIO/nome-do-repositorio.git](https://github.com/SEU-USUARIO/nome-do-repositorio.git)
```

2. Instale as dependências listadas no requirements.txt:
```bash
pip install -r requirements.txt
```

3. Execute o script de ETL para gerar a camada Processed:
```bash
python scripts/etl_pipeline.py
```

4. Abra o Jupyter Notebook para visualizar as consultas SQL e as agregações de negócio:
```bash
jupyter notebook notebooks/pyspark_eda.ipynb
```