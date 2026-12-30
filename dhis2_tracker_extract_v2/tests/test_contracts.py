"""Tests des contrats de schéma."""

from __future__ import annotations

import contracts
import polars as pl
import pytest

# Types attendus pour chaque colonne fixe des fichiers traités, exprimés en types PostgreSQL : ce sont
# ceux que les consommateurs lisent aujourd'hui (repris des tables v1, relevés le 2026-12-24).
EXPECTED_DB_TYPES = {
    "event_id": "text",
    "status": "text",
    "program_id": "text",
    "tracked_entity_id": "text",
    "program_stage_id": "text",
    "enrollment_id": "text",
    "organisation_unit_id": "text",
    "occurred_at": "timestamp without time zone",
    "created_at": "timestamp without time zone",
    "updated_at": "timestamp without time zone",
    "data_element_id": "text",
    "value": "text",
    "value_norm": "text",
    "enrolled_at": "timestamp without time zone",
    "enrollment_org_unit": "text",
    "created_at_tei": "date",
    "updated_at_tei": "date",
    "program_stage_name": "text",
    "data_element_name": "text",
    "value_type": "text",
    "option_set_id": "text",
}
POLARS_TO_PG = {pl.String: "text", pl.Datetime("us"): "timestamp without time zone", pl.Date: "date"}


def test_schema_traite_types_attendus() -> None:
    """Le contrat des fichiers traités donne exactement les types attendus, colonne par colonne."""
    actual = {col: POLARS_TO_PG[dtype] for col, dtype in contracts.PROCESSED_SCHEMA.items()}
    assert actual == EXPECTED_DB_TYPES
    assert pl.String == contracts.DYNAMIC_DTYPE


def _processed_row(**overrides: object) -> pl.DataFrame:
    row = dict.fromkeys(contracts.PROCESSED_REQUIRED, "x") | {
        "occurred_at": "2026-11-01T10:00:00",
        "created_at": "2026-11-01T10:00:00",
        "updated_at": "2026-11-01T10:00:00",
    }
    return pl.DataFrame([row | overrides])


def test_colonnes_dynamiques_et_base_ajoutee() -> None:
    """Colonne inconnue (attribut) -> texte ; colonne Null -> texte ; base non obligatoire ajoutée vide."""
    df = _processed_row().with_columns(pl.lit(34).alias("MVE - Age(ans)"), pl.lit(None).alias("level_5_name"))
    out = contracts.enforce_schema(df, contracts.PROCESSED_SCHEMA, required=contracts.PROCESSED_REQUIRED)
    assert out.schema["MVE - Age(ans)"] == pl.String
    assert out["MVE - Age(ans)"].to_list() == ["34"]
    assert out.schema["level_5_name"] == pl.String
    assert out.schema["created_at"] == pl.Datetime("us")
    # created_at_tei absent (aucun TEI dans le lot) : ajouté vide et typé.
    assert out.schema["created_at_tei"] == pl.Date
    assert out["created_at_tei"].to_list() == [None]


def test_drapeaux_optionnels() -> None:
    """Les drapeaux de suppression gardent leur type booléen en staging."""
    df = _processed_row().with_columns(pl.lit(None).alias("deleted"))
    out = contracts.enforce_schema(
        df, contracts.PROCESSED_SCHEMA, required=contracts.PROCESSED_REQUIRED, optional=contracts.FLAGS_SCHEMA
    )
    assert out.schema["deleted"] == pl.Boolean
    assert "enrollment_deleted" not in out.columns


def test_colonne_obligatoire_manquante() -> None:
    """Une colonne de base obligatoire absente est une erreur."""
    df = _processed_row().drop("value_norm")
    with pytest.raises(ValueError, match="value_norm"):
        contracts.enforce_schema(df, contracts.PROCESSED_SCHEMA, required=contracts.PROCESSED_REQUIRED)


def test_conversion_impossible() -> None:
    """Une valeur non convertible au type contractuel est une erreur."""
    df = _processed_row(occurred_at="pas une date")
    with pytest.raises(ValueError, match="Conversion"):
        contracts.enforce_schema(df, contracts.PROCESSED_SCHEMA, required=contracts.PROCESSED_REQUIRED)
