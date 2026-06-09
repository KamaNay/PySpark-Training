import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import unix_timestamp, round, avg

def create_spark_session():
    """Inicializa e retorna uma sessão do Spark configurada."""
    return SparkSession.builder \
        .appName("Mobilidade_Urbana_ETL") \
        .config("spark.sql.shuffle.partitions", "50") \
        .getOrCreate()

def extract_data(spark, data_dir):
    """Lê os arquivos brutos (Parquet e CSV) e retorna os DataFrames."""
    print("Iniciando a extração dos dados...")
    
    # Lendo as corridas de Janeiro e Fevereiro de 2026
    df_jan = spark.read.parquet(f"{data_dir}/yellow_tripdata_2026-01.parquet")
    df_feb = spark.read.parquet(f"{data_dir}/yellow_tripdata_2026-02.parquet")
    
    # Unindo os dois meses em um único DataFrame massivo
    df_trips = df_jan.union(df_feb)
    
    # Lendo o arquivo de mapeamento de zonas
    df_zones = spark.read.option('header', 'true').csv(f"{data_dir}/taxi_zone_lookup.csv")
    
    return df_trips, df_zones

def transform_data(df_trips, df_zones):
    """Aplica regras de negócio, limpeza e cruzamento (JOIN) dos dados."""
    print("Iniciando as transformações de limpeza e enriquecimento...")
    
    # 1. Tratamento de Nulos: Assumindo 1 passageiro onde não há informação
    df_clean = df_trips.fillna({'passenger_count': 1})
    
    # 2. Engenharia de Features: Calculando a duração da corrida em minutos
    df_clean = df_clean.withColumn(
        'trip_duration',
        round((unix_timestamp('tpep_dropoff_datetime') - unix_timestamp('tpep_pickup_datetime')) / 60, 1)
    )
    
    # 3. Padronização e Limpeza de Colunas
    df_selected = df_clean.select(
        'tpep_pickup_datetime', 'tpep_dropoff_datetime', 'trip_duration',
        'payment_type', 'passenger_count', 'trip_distance', 'fare_amount', 
        'total_amount', 'PULocationID', 'DOLocationID', 'Airport_fee'
    ).withColumnsRenamed({
        'tpep_pickup_datetime': 'pu_datetime',
        'tpep_dropoff_datetime': 'do_datetime',
        'PULocationID': 'pu_location_id',
        'DOLocationID': 'do_location_id',
        'Airport_fee': 'airport_fee'
    })
    
    # 4. Enriquecimento: JOIN com a tabela de zonas para pegar o nome do bairro de origem
    df_joined = df_selected.join(
        df_zones, 
        df_selected.pu_location_id == df_zones.LocationID, 
        'left'
    )
    
    # Removendo colunas redundantes após o join e renomeando a coluna de Bairro
    df_final = df_joined.drop('LocationID', 'Zone', 'service_zone') \
                        .withColumnsRenamed({'Borough': 'pu_boro'})
                        
    return df_final

def create_datamarts(df_final):
    """Cria tabelas agregadas (DataMarts) prontas para relatórios de BI."""
    print("Gerando DataMarts agregados...")
    
    # DataMart 1: Faturamento e Volume médio por Bairro (Borough)
    dm_borough = df_final.groupBy('pu_boro') \
        .agg(
            round(avg('total_amount'), 2).alias('avg_total_amount'),
            round(avg('trip_distance'), 2).alias('avg_distance')
        ).sort('avg_total_amount', ascending=False)
        
    return dm_borough

def load_data(df_final, dm_borough, output_dir):
    """Salva os dados processados de volta no disco em formato otimizado."""
    print("Salvando os dados processados em formato Parquet...")
    
    # Salvando a tabela fato (granular)
    df_final.write.mode('overwrite').parquet(f"{output_dir}/fact_trips_clean")
    
    # Salvando o datamart (agregado)
    dm_borough.write.mode('overwrite').parquet(f"{output_dir}/dm_borough_stats")
    
    print("Processo de carga finalizado com sucesso!")

def main():
    # 1. Descobre o caminho absoluto de onde ESTE script está salvo (.../scripts/)
    CAMINHO_SCRIPT = os.path.dirname(os.path.abspath(__file__))
    
    # 2. Sobe um nível para a raiz do projeto e entra nas pastas corretas
    DATA_DIR = os.path.abspath(os.path.join(CAMINHO_SCRIPT, "../data/raw"))
    OUTPUT_DIR = os.path.abspath(os.path.join(CAMINHO_SCRIPT, "../data/processed"))
    
    print(f"Buscando dados em: {DATA_DIR}")
    print(f"Salvando dados em: {OUTPUT_DIR}")
    
    spark = create_spark_session()
    
    try:
        # Pipeline de Execução
        df_trips, df_zones = extract_data(spark, DATA_DIR)
        df_final = transform_data(df_trips, df_zones)
        dm_borough = create_datamarts(df_final)
        load_data(df_final, dm_borough, OUTPUT_DIR)
        
    except Exception as e:
        print(f"Erro na execução do pipeline: {e}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()