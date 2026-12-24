"""Tests des décisions du pipeline : point de départ du curseur selon le mode, paramètres."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pipeline
import pytest
import storage

if TYPE_CHECKING:
    from pathlib import Path


def _run(base: Path, **overrides: object) -> pipeline.RunConfig:
    run = pipeline.RunConfig(
        program_uids=["P"],
        org_unit_parent="ou1",
        occurred_after=None,
        occurred_before=None,
        full_refresh=False,
        started_at=datetime(2026, 12, 24, 6, 0, 12, tzinfo=UTC),
        base=base,
    )
    return replace(run, **overrides)


def test_premiere_execution_sans_filigrane(tmp_path: Path) -> None:
    """Sans filigrane, l'extraction part du début."""
    run = _run(tmp_path)
    assert pipeline.prepare_program(run, storage.ProgramPaths(tmp_path, "prog")) is None


def test_incremental_depuis_le_filigrane(tmp_path: Path) -> None:
    """Avec filigrane, il sert de point de départ du curseur."""
    storage.write_watermark(tmp_path, "prog", "2026-12-24T03:00:00")
    run = _run(tmp_path)
    assert pipeline.prepare_program(run, storage.ProgramPaths(tmp_path, "prog")) == "2026-12-24T03:00:00"
    assert run.watermark_value == "2026-12-24T06:00:12"
    assert run.run_id == "20261224T060012"


def test_fenetre_manuelle_ignore_le_filigrane(tmp_path: Path) -> None:
    """Une fenêtre manuelle ignore le filigrane et n'est pas un rechargement."""
    storage.write_watermark(tmp_path, "prog", "2026-12-24T03:00:00")
    run = _run(tmp_path, occurred_after="2026-11-01", full_refresh=True)
    assert run.manual_window
    assert not run.rebuild  # comme la v1 : full_refresh sans effet avec une fenêtre
    assert pipeline.prepare_program(run, storage.ProgramPaths(tmp_path, "prog")) is None


def test_rechargement_vide_la_file_et_ignore_le_filigrane(tmp_path: Path) -> None:
    """Le rechargement complet ignore le filigrane et vide retrieved/ et _rebuild/."""
    storage.write_watermark(tmp_path, "prog", "2026-12-24T03:00:00")
    paths = storage.ProgramPaths(tmp_path, "prog", rebuild=True)
    leftover = paths.retrieved("events") / "prog_20261223T000000_b001.parquet"
    leftover.parent.mkdir(parents=True)
    leftover.write_bytes(b"")
    (tmp_path / "data" / "_rebuild" / "prog").mkdir(parents=True)

    run = _run(tmp_path, full_refresh=True)
    assert pipeline.prepare_program(run, paths) is None
    assert not leftover.exists()
    assert not (tmp_path / "data" / "_rebuild" / "prog").exists()


def test_reprise_conserve_les_lots_restants(tmp_path: Path) -> None:
    """En incrémental, les lots laissés par un run interrompu restent dans la file."""
    paths = storage.ProgramPaths(tmp_path, "prog")
    leftover = paths.retrieved("events") / "prog_20261223T000000_b001.parquet"
    leftover.parent.mkdir(parents=True)
    leftover.write_bytes(b"")
    pipeline.prepare_program(_run(tmp_path), paths)
    assert leftover.exists()


def test_validate_date_rejette_format_invalide() -> None:
    """Seul le format YYYY-MM-DD (ou l'absence de date) est accepté."""
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        pipeline.validate_date("31/05/2026", "occurred_after")
    pipeline.validate_date("2026-05-31", "occurred_after")  # ok
    pipeline.validate_date(None, "occurred_after")  # ok


def test_memory_mb_positif() -> None:
    """La mémoire courante et le pic sont mesurés."""
    rss, peak = pipeline.memory_mb()
    assert rss > 0
    assert peak > 0
