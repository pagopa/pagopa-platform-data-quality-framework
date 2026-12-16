from .base import AppConfig

TEST_CONFIG = AppConfig(
    env="test",
    github_api_base_url="https://api.github.com",
    contract_path="src/data/pagopa/gpd/silver/dc-gpd-payment_option.yaml",
    default_repository="carlomanco-qty/qty-data-contracts",
    default_ref="main",
    soda_host="cloud.soda.io",
    data_source="pagopa_qa",
    table_limit=0,
    results_database="pagopa_dev",
    results_write_enabled=True,
    # se la tabella esiste già in metastore, lasciare None: la CREATE TABLE IF NOT EXISTS sarà
    # comunque no-op. Valorizzare solo se si vuole che il primo run la crei su un path S3 specifico,
    # es. "s3a://pdnd-prod-dl-1/warehouse/tablespace/external/hive/pagopa_qa.db/silver_dqf_gpd_results"
    results_table_location=None,
    # Nuovo storage di UAT, in prova prima dello switch di prod.
    # ATTENZIONE: quando anche prod scrivera' qui, riportare account e credential a
    # None (o usare un altro container): i path dei blob non contengono l'ambiente,
    # quindi test sovrascriverebbe i file di prod (stesso dominio e dataset).
    ext_storage_account="pagopauitncoresftpsa",
    ext_storage_credential="dqf-azure-blob-sas-test",
)
