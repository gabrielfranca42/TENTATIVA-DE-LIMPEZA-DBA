import pyodbc
import polars as pl

# Modulos anteriores omitidos para foco na nova integracao
# def extrair_dados_access(...)
# def executar_pipeline_limpeza(...)
# def analisar_cardinalidade(...)

def carregar_dados_postgresql(df_limpo: pl.DataFrame, uri_conexao: str, nome_tabela_destino: str) -> None:
    """
    Persiste o DataFrame do Polars no PostgreSQL utilizando o protocolo 
    binário ADBC para máxima vazão de I/O.
    """
    print(f"Iniciando transferência binária para PostgreSQL na tabela: {nome_tabela_destino}")
    
    try:
        # A função write_database requer a especificação do motor (engine).
        # A escolha de 'adbc' garante a execução do COPY BINARY nativo.
        linhas_afetadas = df_limpo.write_database(
            table_name=nome_tabela_destino,
            connection=uri_conexao,
            if_table_exists="replace", # Justificativa: Tratando-se de migração legada, substituímos a staging table.
            engine="adbc"
        )
        print(f"Carga concluída. Total de registos transferidos: {linhas_afetadas}")
        
    except Exception as e:
        print(f"Erro técnico durante a execução do protocolo de carga: {str(e)}")
        # Em sistemas produtivos, deve-se implementar loging.error() e rollback estruturado.

# === Execução Integrada (Pipeline ETL Completo) ===
if __name__ == "__main__":
    # 0. Definição de Variáveis de Ambiente e Conexão
    CAMINHO_BD_ORIGEM = r"C:\dados\banco_legado.accdb"
    TABELA_ORIGEM = "tabela_suja"
    TABELA_DESTINO = "stg_lotacao_limpa"
    
    # Template RFC 3986 para PostgreSQL: postgresql://[user]:[password]@[host]:[port]/[database]
    URI_POSTGRESQL = "postgresql://utilizador:senha_forte@localhost:5432/banco_dw"
    
    # 1. Extract (Extração ODBC)
    df_extraido = extrair_dados_access(CAMINHO_BD_ORIGEM, TABELA_ORIGEM)
    
    # 2. Transform (Processamento Vetorial Lazy-to-Eager)
    df_final = executar_pipeline_limpeza(df_extraido)
    
    # Validação (Opcional)
    df_estatistica = analisar_cardinalidade(df_final)
    print("\nAmostra de Cardinalidade Pós-Limpeza:")
    print(df_estatistica.head(5))
    
    # 3. Load (Carga ADBC)
    carregar_dados_postgresql(df_final, URI_POSTGRESQL, TABELA_DESTINO)