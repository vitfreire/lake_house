import duckdb
import pandas as pd
from prefect import flow, task
import os

csv_url = "https://drive.google.com/uc?export=download&id=1_bzOeXtDmlOnSLoW7IpLT_vNWxvJ-VJB"
df = pd.read_csv(csv_url)
print(df.head())

# Salvar como Parquet
parquet_path = "dados_bronze.parquet"
df.to_parquet(parquet_path, index=False)

print(f"Arquivo Parquet salvo em: {parquet_path}")

print("Conectando ao banco local DuckDB...")
con = duckdb.connect("mini_lakehouse.duckdb")

print("Criando tabela 'bronze' com os dados do Parquet")
con.execute(f"""
    CREATE OR REPLACE TABLE bronze AS
    SELECT * FROM read_parquet('{parquet_path}')
""")
print("Tabela 'bronze' criada com sucesso.")

print("Executando consulta SQL: SELECT * FROM bronze LIMIT 5")
resultado = con.execute("SELECT * FROM bronze LIMIT 5").fetchdf()
print(resultado)
con.close()
print("Processo concluído. Arquivos gerados:")


@task
def ler_bronze(parquet_path: str) -> pd.DataFrame:
    if not os.path.exists(parquet_path):
        raise FileNotFoundError(f"Arquivo não encontrado: {parquet_path}")
    df = pd.read_parquet(parquet_path)
    print("Bronze lido com sucesso.")
    return df


@task
def transformar_silver(df: pd.DataFrame) -> pd.DataFrame:
    df = df.drop_duplicates()
    df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]
    print("Transformações aplicadas (Silver).")
    return df


@task
def salvar_silver_no_duckdb(df: pd.DataFrame, db_path: str, table_name: str):
    con = duckdb.connect(db_path)
    con.execute(f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM df")
    con.close()
    print(f"Tabela '{table_name}' salva com sucesso no DuckDB.")


@flow(name="pipeline_silver_local")
def pipeline_silver(
    parquet_path: str = "dados_bronze.parquet",
    db_path: str = "mini_lakehouse.duckdb",
    silver_table: str = "silver"
):
    df_bronze = ler_bronze(parquet_path)
    df_silver = transformar_silver(df_bronze)
    salvar_silver_no_duckdb(df_silver, db_path, silver_table)


if __name__ == "__main__":
    pipeline_silver.serve(
        name="silver_etl_cron",
        cron="0 7 * * *",
    )
