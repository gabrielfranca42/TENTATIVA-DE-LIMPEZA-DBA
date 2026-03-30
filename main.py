import pyodbc
import polars as pl

def extrair_dados_access(caminho_arquivo: str, nome_tabela: str) -> pl.DataFrame:
    """
    Estabelece conexão ODBC com o MS Access e extrai a tabela
    diretamente para a memória Arrow (Polars).
    """
    string_conexao = (
        r"DRIVER={Microsoft Access Driver (*.mdb, *.accdb)};"
        rf"DBQ={caminho_arquivo};"
    )

    query_sql = f"SELECT * FROM {nome_tabela};"

    print("Estabelecendo comunicação ODBC com o arquivo Access...")
    
    with pyodbc.connect(string_conexao) as conexao:
        print("Executando extração vetorial em memória (Polars)...")
        # Extração eager direto do banco
        df_bruto = pl.read_database(
            query=query_sql,
            connection=conexao
        )
        
    return df_bruto

def executar_pipeline_limpeza(df_bruto: pl.DataFrame) -> pl.DataFrame:
    """
    Executa a limpeza vetorial convertendo o DataFrame em LazyFrame
    para otimização de memória via Query DAG.
    """
    print("Iniciando DAG de limpeza e padronização vetorial...")
    
    # Início do processamento Lazy
    query = (
        df_bruto.lazy()
        .drop_nulls(subset=["lotacao"])
        .with_columns(
            pl.col("lotacao")
            .str.to_lowercase()
            .str.replace_all(r"[^\w\s]", "") # Regex: remove pontuação
            .str.replace_all(r"\s+", " ")    # Regex: padroniza espaços
            .str.strip_chars()               # Trim de bordas
            .alias("lotacao_padronizada")
        )
        .with_columns(
            pl.col("lotacao_padronizada")
            .str.replace_all(r"\bsec\b", "secretaria")
            .str.replace_all(r"\bdep\b|\bdepto\b", "departamento")
            .str.replace_all(r"\bcoord\b", "coordenadoria")
        )
    )

    # Execução (Materialização): Dispara o uso de todos os núcleos do Ryzen 5
    print("Materializando resultados em memória...")
    df_limpo = query.collect() 
    
    return df_limpo

def analisar_cardinalidade(df: pl.DataFrame) -> pl.DataFrame:
    """
    Agrupa os dados limpos para identificar a entropia restante.
    """
    resumo_entropia = (
        df.group_by("lotacao_padronizada")
        .agg(pl.len().alias("frequencia"))
        .sort("frequencia", descending=True)
    )
    return resumo_entropia

# === Execução Integrada (Pipeline ETL) ===
if __name__ == "__main__":
    # Parâmetros de Origem
    CAMINHO_BD = r"C:\dados\banco_legado.accdb"
    NOME_TABELA = "tabela_suja"
    
    # 1. Extract
    df_extraido = extrair_dados_access(CAMINHO_BD, NOME_TABELA)
    
    # 2. Transform
    df_final = executar_pipeline_limpeza(df_extraido)
    
    # 3. Validação Analítica
    df_estatistica = analisar_cardinalidade(df_final)
    print("\nTop 20 Lotações Padronizadas (Validação de Entropia):")
    print(df_estatistica.head(20))