"""Tests du stockage fichiers : fusion mensuelle, reconstruction, filigrane, verrou."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import polars as pl
import storage

if TYPE_CHECKING:
    from pathlib import Path

SCHEMA = {"event_id": pl.String, "created_at": pl.Datetime("us"), "value": pl.String}


def _batch(path: Path, rows: list[tuple], **extra: list) -> Path:
    """Écrit un lot (event_id, created_at, value) + colonnes supplémentaires.

    Returns
    -------
    Path
        Le chemin du fichier écrit.
    """
    df = pl.DataFrame(
        {
            "event_id": [r[0] for r in rows],
            "created_at": [r[1] for r in rows],
            "value": [r[2] for r in rows],
            **extra,
        },
        schema_overrides={"created_at": pl.Datetime("us"), **dict.fromkeys(extra, pl.Boolean)},
    )
    storage.write_parquet_atomic(df, path)
    return path


def _content(folder: Path, month: str) -> list[tuple]:
    df = pl.read_parquet(folder / f"{month}.parquet")
    return sorted(df.select("event_id", "value").iter_rows())


NOV, DEC = datetime(2026, 11, 3), datetime(2026, 12, 9)


def test_merge_route_par_mois_et_upsert_dernier_lot(tmp_path: Path) -> None:
    """Un fichier par mois de created_at ; le lot le plus récent remplace toutes les lignes de sa clé."""
    out = tmp_path / "out"
    b1 = _batch(
        tmp_path / "b1.parquet", [("e1", NOV, "a"), ("e1", NOV, "b"), ("e2", DEC, "x"), ("e3", None, "z")]
    )
    months = storage.merge_into_monthly([b1], out, key="event_id", schema=SCHEMA)
    assert months == ["2026-11", "2026-12", "unknown"]
    assert _content(out, "2026-11") == [("e1", "a"), ("e1", "b")]

    # e1 revient avec une seule valeur dans deux lots : le dernier gagne, toutes ses anciennes lignes partent.
    b2 = _batch(tmp_path / "b2.parquet", [("e1", NOV, "old")])
    b3 = _batch(tmp_path / "b3.parquet", [("e1", NOV, "new")])
    storage.merge_into_monthly([b2, b3], out, key="event_id", schema=SCHEMA)
    assert _content(out, "2026-11") == [("e1", "new")]
    assert _content(out, "2026-12") == [("e2", "x")]  # mois non touché
    assert not (out / "_spool").exists()


def test_merge_ecarte_les_supprimes_comme_la_v1(tmp_path: Path) -> None:
    """drop_deleted : lignes supprimées écartées (nul = actif), drapeaux retirés."""
    out = tmp_path / "out"
    b1 = _batch(
        tmp_path / "b1.parquet",
        [("e1", NOV, "v1"), ("e2", NOV, "v1"), ("e3", NOV, "v1")],
        deleted=[False, True, None],
        enrollment_deleted=[False, False, False],
    )
    storage.merge_into_monthly([b1], out, key="event_id", schema=SCHEMA, drop_deleted=True)
    assert _content(out, "2026-11") == [("e1", "v1"), ("e3", "v1")]
    assert set(pl.read_parquet(out / "2026-11.parquet").columns) == {"event_id", "created_at", "value"}

    # e1 supprimé ensuite (enrôlement supprimé) : ses lignes disparaissent.
    b2 = _batch(tmp_path / "b2.parquet", [("e1", NOV, "v2")], deleted=[False], enrollment_deleted=[True])
    storage.merge_into_monthly([b2], out, key="event_id", schema=SCHEMA, drop_deleted=True)
    assert _content(out, "2026-11") == [("e3", "v1")]

    # Plus aucune ligne active dans le mois : le fichier est retiré.
    b3 = _batch(tmp_path / "b3.parquet", [("e3", NOV, "v3")], deleted=[True])
    storage.merge_into_monthly([b3], out, key="event_id", schema=SCHEMA, drop_deleted=True)
    assert not (out / "2026-11.parquet").exists()


def test_merge_compile_garde_les_supprimes(tmp_path: Path) -> None:
    """Sans drop_deleted (compiled/), les supprimés restent avec leur drapeau."""
    out = tmp_path / "out"
    b1 = _batch(tmp_path / "b1.parquet", [("e1", NOV, "v1"), ("e2", NOV, "v1")], deleted=[False, True])
    storage.merge_into_monthly([b1], out, key="event_id", schema=SCHEMA)
    df = pl.read_parquet(out / "2026-11.parquet").sort("event_id")
    assert df["deleted"].to_list() == [False, True]
    assert df.schema["deleted"] == pl.Boolean


def test_merge_evolution_de_schema(tmp_path: Path) -> None:
    """Une colonne apparue plus tard est nulle pour les anciens fichiers à la lecture."""
    out = tmp_path / "out"
    storage.merge_into_monthly(
        [_batch(tmp_path / "b1.parquet", [("e1", NOV, "a")])], out, key="event_id", schema=SCHEMA
    )
    b2 = tmp_path / "b2.parquet"
    pl.DataFrame(
        {"event_id": ["e2"], "created_at": [DEC], "value": ["b"], "Nouvel attribut": [None]},
        schema_overrides={"created_at": pl.Datetime("us")},
    ).write_parquet(b2)
    storage.merge_into_monthly([b2], out, key="event_id", schema=SCHEMA)
    # La colonne entièrement nulle (type Null) est écrite en texte (colonne dynamique).
    assert pl.read_parquet(out / "2026-12.parquet").schema["Nouvel attribut"] == pl.String

    df = storage.scan_monthly(out).collect().sort("event_id")
    assert df["Nouvel attribut"].to_list() == [None, None]
    assert df["value"].to_list() == ["a", "b"]


def test_swap_rebuild_remplace_et_retire_les_mois_purges(tmp_path: Path) -> None:
    """Le rechargement complet remplace les mois vivants et supprime ceux qui n'existent plus."""
    live = storage.ProgramPaths(tmp_path, "prog")
    rebuild = storage.ProgramPaths(tmp_path, "prog", rebuild=True)
    storage.merge_into_monthly(
        [_batch(tmp_path / "old.parquet", [("e1", NOV, "old"), ("e9", DEC, "purgé")])],
        live.processed(),
        key="event_id",
        schema=SCHEMA,
    )
    storage.merge_into_monthly(
        [_batch(tmp_path / "new.parquet", [("e1", NOV, "new")])],
        rebuild.processed(),
        key="event_id",
        schema=SCHEMA,
    )
    assert _content(live.processed(), "2026-11") == [("e1", "old")]  # vivant intact avant le swap

    storage.swap_rebuild(rebuild)
    assert _content(live.processed(), "2026-11") == [("e1", "new")]
    assert not (live.processed() / "2026-12.parquet").exists()
    assert not (tmp_path / "data" / "_rebuild" / "prog").exists()


def test_filigrane_json(tmp_path: Path) -> None:
    """Le filigrane est lu et écrit par programme, sans toucher aux autres."""
    assert storage.read_watermark(tmp_path, "a") is None
    storage.write_watermark(tmp_path, "a", "2026-12-24T06:00:12")
    storage.write_watermark(tmp_path, "b", "2026-12-24T09:00:00")
    assert storage.read_watermark(tmp_path, "a") == "2026-12-24T06:00:12"
    state = json.loads((tmp_path / "state" / "watermarks.json").read_text(encoding="utf-8"))
    assert state == {"a": "2026-12-24T06:00:12", "b": "2026-12-24T09:00:00"}


def test_verrou_actif_mort_et_libere(tmp_path: Path) -> None:
    """Un verrou vivant bloque un second run ; un verrou sans battement récent est repris."""
    first = storage.RunLock(tmp_path, "run1")
    assert first.acquire()
    assert not storage.RunLock(tmp_path, "run2").acquire()

    # Battement vieux de 2 h : verrou mort, repris par le run suivant.
    old = (datetime.now(UTC) - timedelta(hours=2)).isoformat()
    first.path.write_text(json.dumps({"run_id": "run1", "heartbeat": old}), encoding="utf-8")
    second = storage.RunLock(tmp_path, "run2")
    assert second.acquire()
    assert second.holder()["run_id"] == "run2"

    second.release()
    assert second.holder() is None
