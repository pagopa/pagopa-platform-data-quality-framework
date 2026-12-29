from .base import AppConfig

# Ambiente delle verifiche congiunte del self service pagoPA: vcluster CDE
# pagopa-pagopa sul servizio prod-dl-cde, raggiungibile solo in VPN.
# Input e output stanno nello stesso DB di test, tutti con prefisso "pagopa_".
# Il prefisso delle tabelle di output non e' configurabile qui: si ottiene
# passando --dl-layer pagopa_silver, che produce
# migrazione_test_selfservice.pagopa_silver_dqf_<domain>_{results|failed_records}.
SELFSERVICE_CONFIG = AppConfig(
    env="selfservice",
    github_api_base_url="https://api.github.com",
    contract_path="src/data/pagopa/gpd/silver/dc-gpd-payment_option.yaml",
    default_repository="carlomanco-qty/qty-data-contracts",
    default_ref="main",
    soda_host="cloud.soda.io",
    data_source="pagopa_selfservice",
    table_limit=0,
    results_database="migrazione_test_selfservice",
    results_write_enabled=True,
    results_table_location=None,
    # Export disattivato: lo storage di UAT riceve i dati di prod.
    ext_storage_account=None,
)
