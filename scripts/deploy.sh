#!/usr/bin/env bash
# =============================================================================
# Deploy del Data Quality framework su Cloudera Data Engineering.
# -----------------------------------------------------------------------------
# Parametrizzato per ambiente: i nomi della resource, del job e del Python env
# su CDE vengono derivati dall'ENV passata da CLI secondo il pattern:
#     RESOURCE = dq-framework-<env>
#     JOB      = dq-quality-<env>
#     PYENV    = dq-framework-pyenv-<env>
#
# La pipeline a runtime legge `ENV` da os.environ (vedi common/config/__init__.py)
# e seleziona dall'AppConfig registry il blocco corrispondente. La variabile
# d'ambiente viene iniettata nel driver/executor Spark via spark.kubernetes.
#
# USO:
#     ./scripts/deploy.sh <ENV> <CDE_VCLUSTER_ENDPOINT> <CDE_CONFIG_PROFILE> [--run]
#
# ESEMPI:
#     # Deploy ambiente test (no run)
#     ./scripts/deploy.sh test \
#         https://<vcluster>.cloudera.site/dex/api/v1 \
#         default
#
#     # Deploy + lancio immediato su prod
#     ./scripts/deploy.sh prod \
#         https://<vcluster>.cloudera.site/dex/api/v1 \
#         default \
#         --run
#
# ENV SUPPORTATI:
#     test       - deploy/run su vcluster CDE (TEST_CONFIG)
#     dev-github - deploy/run su vcluster CDE leggendo contract da GitHub
#     prod       - deploy/run produzione (PROD_CONFIG)
#     selfservice - ambiente delle verifiche congiunte self service
#                  (SELFSERVICE_CONFIG, DB migrazione_test_selfservice, solo in VPN)
#     (env=dev non e' deployabile: gira solo in locale dentro al Dev Container)
#
# PREREQUISITI (una tantum):
#     1. `cde` CLI installato e autenticato
#     2. Workload credential configurate sul vcluster (lo script ne verifica
#        l'esistenza ma non le crea, perche' contengono segreti):
#          - `github-token` (chiave `token`): sempre;
#          - `soda-creds` (chiavi `api_key`, `api_secret`): tutti gli ENV tranne
#            selfservice, dove Soda Cloud e' spento e il segreto non viene letto;
#          - SAS del container Azure per l'export verso Superset (chiave
#            `sas_token`): solo se l'ENV ha AppConfig.ext_storage_credential
#            valorizzato, che e' anche il nome della credential.
#     3. Pacchetto Python `build` installato in locale (`pip install build`)
#
#     Il Python env resource dq-framework-pyenv-<env> NON e' piu' un
#     prerequisito: se manca lo script lo crea da requirements.txt e aspetta
#     che la build sia pronta. Se esiste gia' non viene ricostruito: dopo un
#     cambio di dipendenze va cancellato a mano (cde resource delete) e il
#     deploy successivo lo ricrea.
#
#     4. Migrazione DDL applicata sulla tabella results dell'ambiente
#        (script: migrations/001_add_watermark_columns.sql)
# =============================================================================

set -euo pipefail

# ----- Argomenti di linea ----------------------------------------------------
if [[ $# -lt 3 ]]; then
    echo "ERRORE: argomenti mancanti."
    echo ""
    echo "Uso: $0 <ENV> <CDE_VCLUSTER_ENDPOINT> <CDE_CONFIG_PROFILE> [--run]"
    echo ""
    echo "Esempi:"
    echo "    $0 test https://<vcluster>.cloudera.site/dex/api/v1 default"
    echo "    $0 prod https://<vcluster>.cloudera.site/dex/api/v1 default --run"
    echo ""
    echo "ENV supportati: test | dev-github | prod"
    exit 1
fi

ENV_NAME="$1"
export CDE_VCLUSTER_ENDPOINT="$2"
export CDE_CONFIG_PROFILE="$3"
RUN_AFTER_DEPLOY="false"
if [[ "${4:-}" == "--run" ]]; then
    RUN_AFTER_DEPLOY="true"
fi

# ----- Validazione ENV -------------------------------------------------------
case "$ENV_NAME" in
    test|dev-github|prod|selfservice)
        ;;
    dev)
        echo "ERRORE: ENV='dev' non e' deployabile su CDE (gira solo in locale)."
        echo "Per il deploy usa: test | dev-github | prod"
        exit 1
        ;;
    *)
        echo "ERRORE: ENV='$ENV_NAME' non riconosciuta."
        echo "Valori validi: test | dev-github | prod | selfservice"
        exit 1
        ;;
esac

# ----- Naming derivato dall'ENV ----------------------------------------------
RESOURCE="dq-framework-${ENV_NAME}"
JOB="dq-quality-${ENV_NAME}"
PYENV="dq-framework-pyenv-${ENV_NAME}"

# Su selfservice le tabelle (input e output) hanno il prefisso "pagopa_": lo si
# ottiene nel nome delle tabelle di output passandolo dentro --dl-layer. I
# contratti vengono dal branch test/selfservice di qty-data-contracts, dove
# dataset e query puntano a migrazione_test_selfservice.pagopa_*.
if [[ "$ENV_NAME" == "selfservice" ]]; then
    DL_LAYER="pagopa_silver"
    CONTRACTS_REF="test/selfservice"
else
    DL_LAYER="silver"
    CONTRACTS_REF="main"
fi

# Workload credential montate nel job. Su selfservice basta github-token: Soda
# Cloud e l'export su Azure sono spenti, e un job che richiama credential
# inesistenti sul vcluster non si potrebbe creare.
CREDENTIALS=(github-token)
if [[ "$ENV_NAME" != "selfservice" ]]; then
    CREDENTIALS+=(soda-creds)
fi
# Il nome della credential dell'export Azure sta solo in AppConfig
# (common/config/<env>.py): letto da li', job e framework usano sempre lo stesso.
EXT_STORAGE_CREDENTIAL="$(ENV="$ENV_NAME" PYTHONPATH=src python3 -c '
from dq_framework.common.config import load_config
print(load_config().ext_storage_credential or "", end="")')"
if [[ -n "$EXT_STORAGE_CREDENTIAL" ]]; then
    CREDENTIALS+=("$EXT_STORAGE_CREDENTIAL")
fi
CREDENTIAL_ARGS=()
for cred in "${CREDENTIALS[@]}"; do
    CREDENTIAL_ARGS+=(--workload-credential "$cred")
done

# Timeout di attesa della build del Python env (secondi).
PYENV_BUILD_TIMEOUT="${PYENV_BUILD_TIMEOUT:-1800}"

# ----- Argomenti del job (entrypoint run_quality) ----------------------------
# Vengono scritti nella definizione del job su CDE, quindi valgono per OGNI run
# e sovrascrivono i default di AppConfig (common/config/<env>.py). Tenerli qui e
# non solo nella UI di CDE e' necessario perche' `cde job update` riscrive la
# spec del job: argomenti impostati a mano dalla UI verrebbero persi al deploy
# successivo. Il DAG puo' comunque sovrascriverli per singolo run.
# I canali verso l'esterno (Soda Cloud, export su Azure) sono spenti: li accende
# chi lancia il run.
JOB_ARGS=(
    --arg "--domain=gec"
    --arg "--dl-layer=${DL_LAYER}"
    --arg "--contract-path=src/data/pagopa/gec/dc-gec-bundles.yaml"
    --arg "--repository=pagopa/pdnd-data-contracts"
    --arg "--ref=${CONTRACTS_REF}"
    --arg "--soda-cloud-enabled=false"
    --arg "--ext-storage-export-results-enabled=false"
    --arg "--ext-storage-export-failed-records-enabled=false"
    --arg "--primary-keys=after.id"
    --arg "--watermark-bootstrap-from=2026-01-01T00:00:00"
)

# ----- Risorse Spark del job --------------------------------------------------
# Senza questi valori un job appena creato parte con i default di CDE (1g di
# memoria). Come per gli argomenti, una modifica fatta dalla UI dura fino al
# deploy successivo. Su selfservice, che e' un altro vcluster, non si toccano.
COMPUTE_ARGS=()
if [[ "$ENV_NAME" != "selfservice" ]]; then
    COMPUTE_ARGS=(
        --driver-cores 1
        --driver-memory 2g
        --executor-cores 2
        --executor-memory 8g
        --initial-executors 2
        --min-executors 1
        --max-executors 6
    )
fi

# ----- Sanity check tooling ---------------------------------------------------
command -v cde     >/dev/null 2>&1 || { echo "ERRORE: 'cde' CLI non trovata in PATH"; exit 1; }
command -v python3 >/dev/null 2>&1 || { echo "ERRORE: 'python3' non trovato"; exit 1; }
python3 -c "import build" >/dev/null 2>&1 || {
    echo "ERRORE: modulo Python 'build' non installato. Esegui: pip install build"
    exit 1
}

echo "================================================================="
echo "  Deploy dq-framework -> CDE"
echo "================================================================="
echo "  ENV       : $ENV_NAME"
echo "  Endpoint  : $CDE_VCLUSTER_ENDPOINT"
echo "  Profile   : $CDE_CONFIG_PROFILE"
echo "  Resource  : $RESOURCE"
echo "  Job       : $JOB"
echo "  Pyenv     : $PYENV"
echo "  Credential: ${CREDENTIALS[*]}"
echo "  Run dopo  : $RUN_AFTER_DEPLOY"
echo "================================================================="

# ----- Build wheel ------------------------------------------------------------
echo ""
echo "[1/4] Build wheel..."
# src/*.egg-info: il layout e' src-based, la egg-info nasce sotto src/ e non
# nella root — un glob solo su *.egg-info la lascerebbe indietro e setuptools
# fallirebbe con "Cannot update time stamp of directory".
rm -rf dist/ build/ *.egg-info src/*.egg-info
python3 -m build --wheel

WHL=$(ls dist/*.whl | head -n1)
if [[ -z "$WHL" ]]; then
    echo "ERRORE: nessuna wheel prodotta sotto dist/"
    exit 1
fi
WHL_NAME=$(basename "$WHL")
echo "       -> $WHL_NAME"

# ----- Resource su CDE (idempotente) -----------------------------------------
echo ""
echo "[2/4] Upload risorse su CDE..."
cde resource create --name "$RESOURCE" --type files 2>/dev/null || true
cde resource upload --name "$RESOURCE" --local-path "$WHL"
cde resource upload --name "$RESOURCE" --local-path launcher.py
echo "       -> wheel e launcher.py caricati su resource '$RESOURCE'"

# ----- Workload credential (solo verifica) -----------------------------------
# Contengono segreti, quindi lo script non le crea: si ferma qui con il comando
# da eseguire, invece di fallire piu' avanti sulla creazione del job.
for cred in "${CREDENTIALS[@]}"; do
    if ! cde credential describe --name "$cred" >/dev/null 2>&1; then
        echo "ERRORE: workload credential '$cred' assente sul vcluster."
        echo "Creala prima del deploy, ad esempio:"
        echo "    cde credential create --name $cred --type workload-credential --workload-cred-json-file <file.json>"
        echo "dove <file.json> contiene le chiavi del segreto, es. {\"token\": \"...\"} per github-token."
        exit 1
    fi
done
echo "       -> workload credential presenti: ${CREDENTIALS[*]}"

# ----- Python env (idempotente) ----------------------------------------------
# Stato della build letto da `cde resource describe`: e' il campo "status" al
# primo livello ("ready" a build finita, verificato con CLI 1.25.0); il motivo
# sta in pythonEnvInfo.statusReason.
pyenv_status() {
    cde resource describe --name "$PYENV" 2>/dev/null | python3 -c '
import json, sys
try:
    print(json.load(sys.stdin).get("status", "unknown"))
except ValueError:
    print("unknown")' || true
}

if cde resource describe --name "$PYENV" >/dev/null 2>&1; then
    echo "       -> Python env '$PYENV' gia' presente (non viene ricostruito)"
else
    echo "       -> Python env '$PYENV' assente, CREATE in corso"
    # requirements.txt e' quello del Dev Container: si escludono pyspark, che
    # sul cluster c'e' gia' e va lasciato alla versione del runtime CDE, e i
    # tool di sviluppo. Le versioni restano definite in un solo file.
    PYENV_REQS="$(mktemp -d)/requirements.txt"
    grep -vE '^[[:space:]]*(pyspark|flake8)([[:space:]=<>!~;#]|$)' requirements.txt > "$PYENV_REQS"
    cde resource create --name "$PYENV" --type python-env --python-version python3
    cde resource upload --name "$PYENV" --local-path "$PYENV_REQS" --resource-path requirements.txt
fi

waited=0
while true; do
    status="$(pyenv_status)"
    case "$status" in
        ready)
            echo "       -> Python env '$PYENV' pronto"
            break
            ;;
        *fail*)
            echo "ERRORE: build del Python env '$PYENV' fallita (stato: $status)."
            echo "Dettagli: cde resource describe --name $PYENV"
            exit 1
            ;;
    esac
    if (( waited >= PYENV_BUILD_TIMEOUT )); then
        echo "ERRORE: Python env '$PYENV' non pronto dopo ${PYENV_BUILD_TIMEOUT}s (stato: $status)."
        exit 1
    fi
    echo "       -> Python env '$PYENV' in build (stato: $status), attendo..."
    sleep 30
    waited=$(( waited + 30 ))
done

# ----- Job create/update ------------------------------------------------------
echo ""
echo "[3/4] Create/update job '$JOB'..."
if cde job describe --name "$JOB" >/dev/null 2>&1; then
    echo "       -> il job esiste gia', UPDATE in corso"
    ACTION_ARGS=(update)
else
    echo "       -> il job non esiste, CREATE in corso"
    ACTION_ARGS=(create --type spark)
fi

cde job "${ACTION_ARGS[@]}" \
    --name "$JOB" \
    --application-file launcher.py \
    --py-file "$WHL_NAME" \
    --mount-1-resource "$RESOURCE" \
    --python-env-resource-name "$PYENV" \
    "${CREDENTIAL_ARGS[@]}" \
    --conf "spark.kubernetes.driverEnv.ENV=${ENV_NAME}" \
    --conf "spark.executorEnv.ENV=${ENV_NAME}" \
    "${COMPUTE_ARGS[@]}" \
    "${JOB_ARGS[@]}"

echo "       -> job '$JOB' pronto (ENV=$ENV_NAME)"

# ----- Run opzionale ----------------------------------------------------------
echo ""
if [[ "$RUN_AFTER_DEPLOY" == "true" ]]; then
    echo "[4/4] Lancio del job..."
    cde job run --name "$JOB"
    echo ""
    echo "Per recuperare l'id dell'ultima run:"
    echo "    cde run list --filter 'job[eq]${JOB}'"
    echo ""
    echo "Per seguire i log driver (sostituisci <RUN_ID>):"
    echo "    cde run logs --id <RUN_ID> --type driver --follow"
else
    echo "[4/4] Skip run (passare --run per lanciare il job subito dopo il deploy)."
    echo ""
    echo "Per lanciarlo manualmente:"
    echo "    cde job run --name $JOB"
fi

echo ""
echo "================================================================="
echo "  Deploy completato (ENV=$ENV_NAME)"
echo "================================================================="
