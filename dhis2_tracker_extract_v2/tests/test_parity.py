"""Parité v1 / v2 sur un faux DHIS2.

La v1 est le **vrai code** de ``dhis2_tracker_extract/toolbox.py`` (chargé à
côté de la copie) suivi de la règle de son upsert en base
(``db_operations.upsert_events``) ; la v2 est le chemin fichiers complet
(lots -> retrieved/ -> enrichissement -> processed/). Trois runs : complet,
incrémental (modification, suppression, nouvel événement), rechargement complet.
"""

from __future__ import annotations

import importlib.util
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

import config
import contracts
import pipeline
import polars as pl
import pytest
import storage
import toolbox
from polars.testing import assert_frame_equal

if TYPE_CHECKING:
    from collections.abc import Callable

    from tests.conftest import FakeApi, FakeTracker

V1_TOOLBOX = Path(__file__).resolve().parents[2] / "dhis2_tracker_extract" / "toolbox.py"


def _load_v1() -> object:
    if not V1_TOOLBOX.exists():
        pytest.skip("pipeline v1 introuvable à côté de la copie")
    spec = importlib.util.spec_from_file_location("v1_toolbox", V1_TOOLBOX)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _v1_upsert(table: pl.DataFrame | None, batch: pl.DataFrame, replace_all: bool = False) -> pl.DataFrame:
    """Règle de l'upsert v1 : retire les event_id du lot, insère les lignes actives sans drapeaux.

    Returns
    -------
    pl.DataFrame
        La table après upsert.
    """
    active = ~pl.any_horizontal(
        pl.col(f).fill_null(False) for f in config.DELETED_FLAGS if f in batch.columns
    )
    new = batch.filter(active).drop(config.DELETED_FLAGS, strict=False)
    if table is None or replace_all:
        return new
    kept = table.filter(~pl.col("event_id").is_in(batch["event_id"].unique().implode()))
    return pl.concat([kept, new], how="diagonal_relaxed")


def _normalise(df: pl.DataFrame) -> pl.DataFrame:
    typed = contracts.enforce_schema(df, contracts.PROCESSED_SCHEMA, required=contracts.PROCESSED_REQUIRED)
    return typed.select(sorted(typed.columns)).sort(["event_id", "data_element_id"], nulls_last=True)


STAGE_DE = pl.DataFrame(
    {
        "program_stage_id": ["S1", "S1", "S1"],
        "program_stage_name": ["Notif", "Notif", "Notif"],
        "data_element_id": ["de_sexe", "de_signes", "de_temp"],
        "data_element_name": ["Sexe", "Symptômes", "Température"],
        "value_type": ["TEXT", "MULTI_TEXT", "NUMBER"],
        "option_set_id": ["os_sexe", "os_signes", None],
        "option_set_name": ["Sexe", "Symptômes", None],
    }
)
OPTIONS = pl.DataFrame(
    {
        "option_set_id": ["os_sexe", "os_sexe", "os_signes", "os_signes"],
        "option_set_name": ["Sexe", "Sexe", "Symptômes", "Symptômes"],
        "option_id": ["o1", "o2", "o3", "o4"],
        "option_code": ["M", "F", "FIEV", "DIAR"],
        "option_name": ["Masculin", "Féminin", "Fièvre", "Diarrhée"],
    }
)
ORG_LEVELS = pl.DataFrame({"id": ["ou1"], "level_1_name": ["RDC"], "level_2_name": ["Nord-Kivu"]})


def _tei(uid: str, age: str, extra: dict[str, str] | None = None) -> dict:
    attrs = {"MVE-N-Sexe": "F", "MVE - Age(ans)": age, **(extra or {})}
    return {
        "trackedEntity": uid,
        "orgUnit": "ou1",
        "createdAt": "2026-11-01T07:00:00.000",
        "updatedAt": "2026-11-01T07:00:00.000",
        "attributes": [{"displayName": k, "value": v} for k, v in attrs.items()],
    }


def _enrollment(uid: str, deleted: bool = False) -> dict:
    return {
        "enrollment": uid,
        "enrolledAt": "2026-11-01T00:00:00.000",
        "orgUnit": "ou1",
        "createdAt": "2026-11-01T06:00:00.000",
        "deleted": deleted,
    }


def test_parite_v1_v2_sur_trois_runs(
    fake_api: type[FakeApi],
    fake_tracker: type[FakeTracker],
    event: Callable[..., dict],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Complet, incrémental puis rechargement complet : v2 == v1 ligne à ligne."""
    v1 = _load_v1()
    # Petits lots et petites pages pour exercer le découpage et le curseur.
    monkeypatch.setattr(config, "MAX_ROWS_PER_BATCH", 4)
    monkeypatch.setattr(config, "PAGE_SIZE", 3)
    dec = "2026-12-03T09:00:00.000"
    api = fake_api(
        events=[
            event(
                "e1", "2026-11-05T10:00:00.000", {"de_sexe": "M", "de_temp": "38"}, tei="t1", enrollment="en1"
            ),
            event("e2", "2026-11-05T10:00:00.000", {"de_signes": "FIEV,DIAR"}, tei="t1", enrollment="en1"),
            event(
                "e3", "2026-11-06T10:00:00.000", {"de_sexe": "F"}, tei="t2", enrollment="en2", deleted=True
            ),
            event("e4", "2026-11-07T10:00:00.000", {"de_sexe": "F"}, tei="t3", enrollment="en3"),
            event("e5", "2026-11-08T10:00:00.000", {"de_temp": "37"}, tei="t2", enrollment="en_absent"),
            event("e6", "2026-11-09T10:00:00.000", None, tei="t2", enrollment="en2"),
            event("e7", "2026-12-04T10:00:00.000", {"de_sexe": "F"}, tei="t2", enrollment="en2", created=dec),
            event(
                "e8",
                "2026-12-05T10:00:00.000",
                {"de_temp": "39"},
                tei="t_absent",
                enrollment="en2",
                created=dec,
            ),
        ],
        enrollments=[_enrollment("en1"), _enrollment("en2"), _enrollment("en3", deleted=True)],
        teis=[_tei("t1", "34"), _tei("t2", "5", {"MVE - Lien épidémiologique": "Oui"}), _tei("t3", "60")],
    )
    tracker = fake_tracker(api)
    de_map, multi = toolbox.build_value_decoder(STAGE_DE, OPTIONS)
    meta = pipeline.Metadata({"P": "prog"}, STAGE_DE, ORG_LEVELS, de_map, multi)
    run = pipeline.RunConfig(
        program_uids=["P"],
        org_unit_parent="ou1",
        occurred_after=None,
        occurred_before=None,
        full_refresh=False,
        started_at=datetime(2026, 12, 20, tzinfo=UTC),
        base=tmp_path,
    )
    lock = storage.RunLock(tmp_path, run.run_id)

    def v1_run(updated_after: str | None) -> pl.DataFrame:
        return v1.extract_tracker(
            tracker,
            "P",
            STAGE_DE,
            de_map,
            multi,
            ORG_LEVELS,
            org_unit_parent="ou1",
            updated_after=updated_after,
        )

    def v2_run(current: pipeline.RunConfig) -> pl.DataFrame:
        paths = storage.ProgramPaths(tmp_path, "prog", rebuild=current.rebuild)
        pipeline.run_program_steps(tracker, current, meta, "P", paths, lock, lambda _m: None)
        return storage.read_processed("prog", tmp_path)

    # Run 1 : complet (aucun filigrane).
    table_v1 = _v1_upsert(None, v1_run(None))
    out_v2 = v2_run(run)
    assert set(out_v2.columns) == set(table_v1.columns)
    assert_frame_equal(_normalise(out_v2), _normalise(table_v1))
    assert sorted(out_v2["event_id"].unique()) == ["e1", "e2", "e5", "e6", "e7", "e8"]  # e3, e4 supprimés
    assert storage.read_watermark(tmp_path, "prog") == "2026-12-20T00:00:00"
    paths = storage.ProgramPaths(tmp_path, "prog")
    assert all(not storage.list_parquet(paths.retrieved(k)) for k in storage.KINDS)
    compiled = storage.scan_monthly(paths.compiled("events")).collect()
    assert compiled.filter(pl.col("event_id") == "e3")["deleted"].to_list() == [True]  # archive brute

    # Run 2 : incrémental. e1 modifié, e2 supprimé, nouvel e9, âge de t1 corrigé.
    changed = "2026-12-21T10:00:00.000"
    events = {e["event"]: e for e in api.events}
    events["e1"].update(updatedAt=changed, dataValues=[{"dataElement": "de_sexe", "value": "F"}])
    events["e2"].update(updatedAt=changed, deleted=True)
    api.events.append(event("e9", changed, {"de_temp": "40"}, tei="t1", enrollment="en1", created=dec))
    api.teis[0] = _tei("t1", "35")
    run2 = replace(run, started_at=datetime(2026, 12, 22, tzinfo=UTC))
    table_v1 = _v1_upsert(table_v1, v1_run("2026-12-20T00:00:00"))
    out_v2 = v2_run(run2)
    assert_frame_equal(_normalise(out_v2), _normalise(table_v1))
    assert "e2" not in out_v2["event_id"].to_list()

    # Run 3 : rechargement complet (e8 purgé de DHIS2 entre-temps).
    api.events = [e for e in api.events if e["event"] != "e8"]
    run3 = replace(run, started_at=datetime(2026, 12, 23, tzinfo=UTC), full_refresh=True)
    table_v1 = _v1_upsert(table_v1, v1_run(None), replace_all=True)
    out_v2 = v2_run(run3)
    assert_frame_equal(_normalise(out_v2), _normalise(table_v1))
    assert "e8" not in out_v2["event_id"].to_list()
    assert not (tmp_path / "data" / "_rebuild").exists() or not any(
        (tmp_path / "data" / "_rebuild").iterdir()
    )
