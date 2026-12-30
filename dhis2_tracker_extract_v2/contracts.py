"""Contrats de schéma (colonne -> type) des fichiers parquet du pipeline.

Seules les colonnes **de base** ont un type fixe. Les colonnes **dynamiques**
(attributs TEI nommés d'après leur ``displayName``, ``level_N_name`` selon la
profondeur de la hiérarchie) peuvent apparaître ou disparaître au fil du temps :
elles sont toujours acceptées et typées en ``DYNAMIC_DTYPE``. Les data elements
ne créent jamais de colonne (format long : une ligne par valeur).

Les types de ``PROCESSED_SCHEMA`` reprennent ceux des tables de la v1 en base
(``mve_*_events``, lus le 2026-12-24) :

- ``pl.String`` <-> ``text`` ;
- ``pl.Datetime("us")`` sans fuseau <-> ``timestamp without time zone`` ;
- ``pl.Date`` <-> ``date``.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping

import polars as pl

DATETIME = pl.Datetime("us")

DYNAMIC_DTYPE = pl.String

# Drapeaux de suppression : présents dans les fichiers bruts et la staging,
# jamais dans les fichiers traités (comme la v1, qui ne les écrit pas en base).
FLAGS_SCHEMA: dict[str, pl.DataType] = {
    "deleted": pl.Boolean,
    "enrollment_deleted": pl.Boolean,
}

RAW_EVENTS_SCHEMA: dict[str, pl.DataType] = {
    "event_id": pl.String,
    "status": pl.String,
    "program_id": pl.String,
    "tracked_entity_id": pl.String,
    "program_stage_id": pl.String,
    "enrollment_id": pl.String,
    "organisation_unit_id": pl.String,
    "occurred_at": DATETIME,
    "created_at": DATETIME,
    "updated_at": DATETIME,
    "deleted": pl.Boolean,
    "data_element_id": pl.String,
    "value": pl.String,
}

RAW_ENROLLMENTS_SCHEMA: dict[str, pl.DataType] = {
    "enrollment_id": pl.String,
    "enrolled_at": DATETIME,
    "enrollment_org_unit": pl.String,
    "enrollment_deleted": pl.Boolean,
    "created_at": DATETIME,
}

# Plus une colonne dynamique par attribut.
RAW_TEI_SCHEMA: dict[str, pl.DataType] = {
    "tracked_entity_id": pl.String,
    "organisation_unit_id": pl.String,
    "created_at": pl.Date,
    "updated_at": pl.Date,
}

# Plus les colonnes dynamiques (attributs TEI, level_N_name).
PROCESSED_SCHEMA: dict[str, pl.DataType] = {
    "event_id": pl.String,
    "status": pl.String,
    "program_id": pl.String,
    "tracked_entity_id": pl.String,
    "program_stage_id": pl.String,
    "enrollment_id": pl.String,
    "organisation_unit_id": pl.String,
    "occurred_at": DATETIME,
    "created_at": DATETIME,
    "updated_at": DATETIME,
    "data_element_id": pl.String,
    "value": pl.String,
    "value_norm": pl.String,
    "enrolled_at": DATETIME,
    "enrollment_org_unit": pl.String,
    "created_at_tei": pl.Date,
    "updated_at_tei": pl.Date,
    "program_stage_name": pl.String,
    "data_element_name": pl.String,
    "value_type": pl.String,
    "option_set_id": pl.String,
}

# Colonnes issues de l'événement lui-même : toujours présentes, leur absence
# signale une erreur. Les autres colonnes de base (jointures) sont ajoutées
# vides si absentes, comme une ligne sans correspondance dans la table v1.
PROCESSED_REQUIRED: frozenset[str] = frozenset(
    [*(c for c in RAW_EVENTS_SCHEMA if c != "deleted"), "value_norm"]
)


def enforce_schema(
    df: pl.DataFrame,
    schema: Mapping[str, pl.DataType],
    required: Collection[str] | None = None,
    optional: Mapping[str, pl.DataType] | None = None,
    dynamic_dtype: pl.DataType = DYNAMIC_DTYPE,
) -> pl.DataFrame:
    """Applique un contrat de schéma avant écriture d'un fichier parquet.

    Parameters
    ----------
    df : pl.DataFrame
        Table à écrire.
    schema : Mapping[str, pl.DataType]
        Colonnes de base et leur type.
    required : Collection[str], optional
        Colonnes de base obligatoires (par défaut : toutes celles de ``schema``).
        Une colonne de base non obligatoire et absente est ajoutée, vide et typée.
    optional : Mapping[str, pl.DataType], optional
        Colonnes typées acceptées mais non ajoutées si absentes (ex. drapeaux de
        suppression dans la staging).
    dynamic_dtype : pl.DataType, optional
        Type de toute autre colonne (colonnes dynamiques).

    Returns
    -------
    pl.DataFrame
        ``df`` avec chaque colonne convertie à son type contractuel.

    Raises
    ------
    ValueError
        Si une colonne obligatoire manque ou ne peut pas être convertie.
    """
    required = set(schema) if required is None else set(required)
    optional = dict(optional or {})
    missing = sorted(required - set(df.columns))
    if missing:
        raise ValueError(f"Colonnes de base manquantes : {', '.join(missing)}.")
    absent = {col: dtype for col, dtype in schema.items() if col not in df.columns}
    df = df.with_columns(pl.lit(None, dtype=dtype).alias(col) for col, dtype in absent.items())
    typed = {**schema, **optional}
    casts = [pl.col(col).cast(typed.get(col, dynamic_dtype), strict=True) for col in df.columns]
    try:
        return df.with_columns(casts)
    except pl.exceptions.PolarsError as exc:
        raise ValueError(f"Conversion au schéma contractuel impossible : {exc}") from exc
