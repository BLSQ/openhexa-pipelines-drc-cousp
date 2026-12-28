"""Compare la sortie v2 (fichiers ``processed/``) aux tables v1 (base du workspace).

À lancer dans un notebook Jupyter OpenHexa du workspace (copier le contenu dans
une cellule, ou ``%run`` ce fichier). **Lecture seule** : rien n'est écrit, ni en
base ni dans les fichiers.

Méthode, mois par mois (mois de ``created_at`` = un fichier v2) :

1. on ne compare que les événements **stables** : ceux dont ``updated_at`` est
   antérieur à ``min(filigrane v1, filigrane v2) - MARGIN_HOURS`` des deux côtés.
   Un événement modifié après la borne peut légitimement différer (un des deux
   pipelines ne l'a pas encore vu) ;
2. ensembles d'``event_id`` : présents d'un seul côté (une suppression dans DHIS2
   après la borne explique un « v1 seul » ou « v2 seul » isolé) ;
3. pour les ``event_id`` communs : lignes ``(event_id, data_element_id)`` d'un
   seul côté, puis nombre de valeurs différentes par colonne commune.

Les écarts de valeurs sont séparés en deux familles :

- **événement** : colonnes de l'événement lui-même et de son décodage
  (``value``, ``value_norm``, dates, catalogue DE, niveaux géographiques). Un
  écart ici est un vrai problème de parité ;
- **références** : enrôlement (``enrolled_at``, ``enrollment_org_unit``) et
  tracked entity (``*_tei``, attributs). La v2 reconstruit ``processed/`` avec
  la dernière version des références ; la v1 garde celle de la dernière
  extraction de l'événement. Un écart ici est attendu (v1 périmée).

Les colonnes présentes d'un seul côté sont listées (attendu après un
``full_refresh`` v2 : les colonnes obsolètes de la v1 ne sont plus là), et un
total d'écarts par colonne, tous mois confondus, termine chaque programme.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from functools import cache
from pathlib import Path

import polars as pl
from openhexa.sdk import workspace
from sqlalchemy import Engine, create_engine, inspect, text

PROGRAMS = ["mve_notification", "mve_contacts"]
BASE = Path(workspace.files_path) / "pipelines" / "dhis2_tracker_extract_v2"
V1_STATE_TABLE = "dhis2_extract_state"
MARGIN_HOURS = 6  # couvre le décalage horaire serveur DHIS2 / UTC et les runs en cours
ROW_KEY = ["event_id", "data_element_id"]
SHOW = 10  # nombre d'exemples affichés par écart
# Colonnes issues de l'événement et de son décodage (le reste vient des références).
EVENT_COLUMNS = {
    "event_id",
    "status",
    "program_id",
    "tracked_entity_id",
    "program_stage_id",
    "enrollment_id",
    "organisation_unit_id",
    "occurred_at",
    "created_at",
    "updated_at",
    "data_element_id",
    "value",
    "value_norm",
    "program_stage_name",
    "data_element_name",
    "value_type",
    "option_set_id",
}


def family(col: str) -> str:
    """Famille d'une colonne : ``événement`` ou ``références``.

    Parameters
    ----------
    col : str
        Nom de colonne.

    Returns
    -------
    str
        ``événement`` (y compris ``level_N_name``) ou ``références``.
    """
    return "événement" if col in EVENT_COLUMNS or col.startswith("level_") else "références"


@cache
def engine() -> Engine:
    """Connexion (lecture) à la base du workspace.

    Returns
    -------
    Engine
        Moteur SQLAlchemy.
    """
    return create_engine(workspace.database_url)


def cutoff_for(program: str) -> datetime | None:
    """Borne de stabilité : min des deux filigranes moins la marge.

    Parameters
    ----------
    program : str
        Nom court du programme.

    Returns
    -------
    datetime | None
        Borne naïve (comme ``updated_at``), ou ``None`` si un filigrane manque.
    """
    with engine().connect() as conn:
        v1 = conn.execute(
            text(f'SELECT last_run_at FROM "{V1_STATE_TABLE}" WHERE program = :p'), {"p": program}
        ).scalar()
    state = BASE / "state" / "watermarks.json"
    v2 = json.loads(state.read_text(encoding="utf-8")).get(program) if state.exists() else None
    if v1 is None or v2 is None:
        print(f"{program} : filigrane absent (v1={v1}, v2={v2}) — comparaison impossible.")
        return None
    v1_utc = v1.astimezone(UTC).replace(tzinfo=None)
    v2_utc = datetime.fromisoformat(v2)
    cutoff = min(v1_utc, v2_utc) - timedelta(hours=MARGIN_HOURS)
    print(f"{program} : filigranes v1={v1_utc:%Y-%m-%d %H:%M}, v2={v2_utc:%Y-%m-%d %H:%M} -> borne {cutoff}")
    return cutoff


def read_v1_month(table: str, month: str) -> pl.DataFrame:
    """Lit les lignes v1 dont ``created_at`` tombe dans le mois (ou est nul pour ``unknown``).

    Parameters
    ----------
    table : str
        Table v1 (``<programme>_events``).
    month : str
        ``AAAA-MM`` ou ``unknown``.

    Returns
    -------
    pl.DataFrame
        Lignes du mois.
    """
    if month == "unknown":
        query, params = f'SELECT * FROM "{table}" WHERE created_at IS NULL', {}
    else:
        start = datetime.strptime(month, "%Y-%m")
        end = (start + timedelta(days=32)).replace(day=1)
        query = f'SELECT * FROM "{table}" WHERE created_at >= :start AND created_at < :end'
        params = {"start": start, "end": end}
    with engine().connect() as conn:
        # types déduits de toutes les lignes : une colonne d'attribut nulle sur les premières
        # lignes serait typée Null, puis la première valeur texte ferait échouer la lecture
        return pl.read_database(query, conn, execute_options={"parameters": params}, infer_schema_length=None)


def stable(df: pl.DataFrame, cutoff: datetime) -> set[str]:
    """``event_id`` dont toutes les lignes sont antérieures à la borne.

    Parameters
    ----------
    df : pl.DataFrame
        Lignes d'un côté.
    cutoff : datetime
        Borne de stabilité.

    Returns
    -------
    set[str]
        Événements stables.
    """
    if df.is_empty():
        return set()
    latest = df.group_by("event_id").agg(pl.col("updated_at").cast(pl.Datetime("us")).max())
    return set(latest.filter(pl.col("updated_at") < cutoff)["event_id"].to_list())


def comparable(df: pl.DataFrame, columns: list[str], ref: pl.DataFrame) -> pl.DataFrame:
    """Aligne les types sur la v2 puis passe tout en texte pour comparer.

    Parameters
    ----------
    df : pl.DataFrame
        Table à aligner.
    columns : list[str]
        Colonnes communes.
    ref : pl.DataFrame
        Table v2 (types de référence).

    Returns
    -------
    pl.DataFrame
        Colonnes communes, en texte.
    """
    exprs = []
    for col in columns:
        dtype = ref.schema[col]
        expr = pl.col(col)
        if dtype.is_temporal():
            expr = expr.cast(dtype, strict=False)
        exprs.append(expr.cast(pl.String).alias(col))
    return df.select(exprs)


def compare_month(program: str, month_file: Path, cutoff: datetime) -> tuple[dict, dict[str, int]]:
    """Compare un mois v2 au même mois v1.

    Parameters
    ----------
    program : str
        Nom court du programme.
    month_file : Path
        Fichier mensuel v2.
    cutoff : datetime
        Borne de stabilité.

    Returns
    -------
    tuple[dict, dict[str, int]]
        Compteurs d'écarts du mois, et nombre d'écarts par colonne.
    """
    month = month_file.stem
    v2 = pl.read_parquet(month_file)
    v1 = read_v1_month(f"{program}_events", month)
    all_v1 = set(v1["event_id"]) if v1.height else set()
    all_v2 = set(v2["event_id"])
    unstable = (all_v1 - stable(v1, cutoff)) | (all_v2 - stable(v2, cutoff))
    only_v1 = all_v1 - all_v2 - unstable
    only_v2 = all_v2 - all_v1 - unstable
    common = (all_v1 & all_v2) - unstable

    columns = sorted(set(v1.columns) & set(v2.columns))
    a = comparable(v1.filter(pl.col("event_id").is_in(common)), columns, v2)
    b = comparable(v2.filter(pl.col("event_id").is_in(common)), columns, v2)
    rows_only_v1 = a.join(b.select(ROW_KEY), on=ROW_KEY, how="anti", nulls_equal=True)
    rows_only_v2 = b.join(a.select(ROW_KEY), on=ROW_KEY, how="anti", nulls_equal=True)
    joined = a.join(b, on=ROW_KEY, how="inner", nulls_equal=True, suffix="_v2")
    col_diffs = {
        col: n
        for col in columns
        if col not in ROW_KEY and (n := joined.filter(pl.col(col).ne_missing(pl.col(f"{col}_v2"))).height)
    }

    result = {
        "mois": month,
        "événements comparés": len(common),
        "instables (exclus)": len(unstable),
        "v1 seul": len(only_v1),
        "v2 seul": len(only_v2),
        "lignes v1 seul": rows_only_v1.height,
        "lignes v2 seul": rows_only_v2.height,
        "écarts événement": sum(n for col, n in col_diffs.items() if family(col) == "événement"),
        "écarts références": sum(n for col, n in col_diffs.items() if family(col) == "références"),
    }
    if only_v1 or only_v2 or rows_only_v1.height or rows_only_v2.height or col_diffs:
        print(f"\n--- {program} {month} ---")
        if only_v1:
            print(f"event_id v1 seul : {sorted(only_v1)[:SHOW]}")
        if only_v2:
            print(f"event_id v2 seul : {sorted(only_v2)[:SHOW]}")
        if rows_only_v1.height:
            print("lignes v1 seul :", rows_only_v1.select(ROW_KEY).head(SHOW))
        if rows_only_v2.height:
            print("lignes v2 seul :", rows_only_v2.select(ROW_KEY).head(SHOW))
        for col, n in col_diffs.items():
            sample = joined.filter(pl.col(col).ne_missing(pl.col(f"{col}_v2")))
            print(
                f"colonne {col} ({family(col)}) : {n} écart(s)",
                sample.select([*ROW_KEY, col, f"{col}_v2"]).head(SHOW),
            )
    return result, col_diffs


def compare_program(program: str) -> pl.DataFrame | None:
    """Compare tous les mois d'un programme et affiche le résumé.

    Parameters
    ----------
    program : str
        Nom court du programme.

    Returns
    -------
    pl.DataFrame | None
        Une ligne par mois, ou ``None`` si la comparaison est impossible.
    """
    cutoff = cutoff_for(program)
    folder = BASE / "data" / "processed" / program
    if cutoff is None or not folder.exists():
        return None
    table = f"{program}_events"
    v1_cols = {c["name"] for c in inspect(engine()).get_columns(table)}
    v2_cols = {col for f in folder.glob("*.parquet") for col in pl.scan_parquet(f).collect_schema()}
    print(f"colonnes v1 seul : {sorted(v1_cols - v2_cols)}")
    print(f"colonnes v2 seul : {sorted(v2_cols - v1_cols)}")
    rows, totals = [], {}
    for month_file in sorted(folder.glob("*.parquet")):
        result, col_diffs = compare_month(program, month_file, cutoff)
        rows.append(result)
        for col, n in col_diffs.items():
            totals[col] = totals.get(col, 0) + n
    summary = pl.DataFrame(rows)
    print(summary)
    if totals:
        by_column = pl.DataFrame(
            {"colonne": list(totals), "famille": [family(c) for c in totals], "écarts": list(totals.values())}
        ).sort(["famille", "écarts"], descending=[False, True])
        with pl.Config(tbl_rows=-1, fmt_str_lengths=60):
            print("\nÉcarts par colonne, tous mois confondus :")
            print(by_column)
    return summary


if __name__ == "__main__":
    results = {program: compare_program(program) for program in PROGRAMS}
