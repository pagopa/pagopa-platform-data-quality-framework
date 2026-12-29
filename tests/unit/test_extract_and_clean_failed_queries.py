"""Test di extract_and_clean_failed_queries (estrazione delle failed-query differite).

Verifica:
    - la chiave 'failed-query-fields', che Soda non conosce, viene rimossa dallo
      YAML passato all'engine
    - query massiva e campi vengono salvati per l'esecuzione differita
    - i check senza failed-query-fields non compaiono in `extracted`
    - fields vuoti/non stringa vengono ignorati senza far esplodere il parsing
    - una query che non inizia con SELECT COUNT(*) produce un errore a log, non
      un'eccezione, e il check resta nello YAML da eseguire
"""
from __future__ import annotations

import logging

import pytest
import yaml

from dq_framework.quality.contract_parser import extract_and_clean_failed_queries

SODACL = """
checks for silver_t:

  - fld__vld__max_due_date__timestamp_length = 0:
      fld__vld__max_due_date__timestamp_length query: |
        SELECT COUNT(*)
        FROM pagopa.silver_t
        WHERE LENGTH(CAST(after.max_due_date AS STRING)) > 16
      failed-query-fields: dl_id, after.iupd, after.max_due_date
      name: fld__vld__max_due_date__timestamp_length

  - massive_check = 0:
      massive_check query: |
        SELECT COUNT(*) FROM pagopa.silver_t WHERE col_x < 0
      name: check_massivo
""".strip()


def test_estrae_query_e_campi_e_rimuove_la_chiave_dallo_yaml():
    cleaned, extracted = extract_and_clean_failed_queries(SODACL)

    # Se la chiave restasse, l'engine Soda fallirebbe sullo schema del check
    assert "failed-query-fields" not in cleaned

    info = extracted["fld__vld__max_due_date__timestamp_length"]
    assert info["fields"] == "dl_id, after.iupd, after.max_due_date"
    assert "SELECT COUNT(*)" in info["query"]

    # Il check massivo non ha failed-query-fields: non va estratto
    assert "check_massivo" not in extracted


def test_lo_yaml_pulito_conserva_query_e_name_del_check():
    cleaned, _ = extract_and_clean_failed_queries(SODACL)
    spec = yaml.safe_load(cleaned)

    check = spec["checks for silver_t"][0]["fld__vld__max_due_date__timestamp_length = 0"]
    assert check["name"] == "fld__vld__max_due_date__timestamp_length"
    assert [k for k in check if k.endswith(" query")], "la chiave della query deve restare nello YAML"


def test_fields_vuoti_non_estraggono_nulla_e_non_sollevano():
    sodacl = SODACL.replace(
        "failed-query-fields: dl_id, after.iupd, after.max_due_date",
        'failed-query-fields: "   "',
    )

    cleaned, extracted = extract_and_clean_failed_queries(sodacl)

    assert extracted == {}
    assert "failed-query-fields" not in cleaned


def _sodacl_con_query(query: str) -> str:
    check = {"c query": query, "failed-query-fields": "sub.a, sub.b", "name": "c"}
    return yaml.safe_dump({"checks for silver_t": [{"c = 0": check}]})


@pytest.mark.parametrize("query", [
    "WITH t AS (SELECT 1 AS a, 2 AS b) SELECT a - b AS difference FROM t",
    "SELECT COUNT(DISTINCT a) FROM silver_t",
])
def test_query_senza_count_iniziale_logga_errore_e_non_blocca(query, caplog):
    with caplog.at_level(logging.ERROR):
        cleaned, extracted = extract_and_clean_failed_queries(_sodacl_con_query(query))

    assert extracted == {}
    assert "Check 'c'" in caplog.text

    # Il check deve restare eseguibile da Soda: si perde solo il dettaglio dei record
    check = yaml.safe_load(cleaned)["checks for silver_t"][0]["c = 0"]
    assert check == {"c query": query, "name": "c"}


def test_query_complessa_racchiusa_in_count_viene_estratta(caplog):
    query = "SELECT COUNT(*)\nFROM (\n  WITH t AS (SELECT 1 AS a, 2 AS b)\n  SELECT a, b FROM t WHERE a < b\n) AS sub"

    with caplog.at_level(logging.ERROR):
        _, extracted = extract_and_clean_failed_queries(_sodacl_con_query(query))

    assert extracted == {"c": {"query": query, "fields": "sub.a, sub.b"}}
    assert not caplog.records


def test_sodacl_non_dict_ritorna_input_invariato():
    cleaned, extracted = extract_and_clean_failed_queries("- solo una lista")

    assert cleaned == "- solo una lista"
    assert extracted == {}
