"""Tests du pipeline : décisions par mode, paramètres, reconstruction, et scénarios de bout en bout.

Les scénarios de bout en bout passent par un faux DHIS2 (``conftest.FakeApi``) et
vérifient le résultat attendu dans ``processed/`` : événements présents, valeurs
décodées, colonnes d'enrôlement et de personne. Ils décrivent le comportement
voulu, sans dépendre d'un autre pipeline.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING

import config
import contracts
import pipeline
import polars as pl
import pytest
import storage
import toolbox

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from tests.conftest import FakeApi, FakeTracker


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
    """Avec filigrane et des données dans latest/, le filigrane sert de point de départ du curseur."""
    storage.write_watermark(tmp_path, "prog", "2026-12-24T03:00:00")
    paths = storage.ProgramPaths(tmp_path, "prog")
    storage.write_parquet_atomic(
        pl.DataFrame({"event_id": ["e1"]}), paths.latest("events") / "2026-11.parquet"
    )
    run = _run(tmp_path)
    assert pipeline.prepare_program(run, paths) == "2026-12-24T03:00:00"
    assert (
        pipeline.describe_mode(run, "2026-12-24T03:00:00", paths) == "incrémental depuis 2026-12-24T03:00:00"
    )
    assert run.watermark_value == "2026-12-24T06:00:12"
    assert run.run_id == "20261224T060012"


def test_latest_vide_ignore_le_filigrane(tmp_path: Path) -> None:
    """latest/ vide (dossiers supprimés) : filigrane ignoré, tout l'historique est extrait."""
    storage.write_watermark(tmp_path, "prog", "2026-12-24T03:00:00")
    paths = storage.ProgramPaths(tmp_path, "prog")
    run = _run(tmp_path)
    assert pipeline.prepare_program(run, paths) is None
    assert pipeline.describe_mode(run, None, paths) == "complet (latest/ vide : filigrane ignoré)"


def test_fenetre_manuelle_ignore_le_filigrane(tmp_path: Path) -> None:
    """Une fenêtre manuelle ignore le filigrane et n'est pas un rechargement."""
    storage.write_watermark(tmp_path, "prog", "2026-12-24T03:00:00")
    run = _run(tmp_path, occurred_after="2026-11-01", full_refresh=True)
    assert run.manual_window
    assert not run.rebuild  # comme la v1 : full_refresh sans effet avec une fenêtre
    assert pipeline.prepare_program(run, storage.ProgramPaths(tmp_path, "prog")) is None


def test_rechargement_vide_la_file_et_ignore_le_filigrane(tmp_path: Path) -> None:
    """Le rechargement complet ignore le filigrane et vide _queue/ et _rebuild/."""
    storage.write_watermark(tmp_path, "prog", "2026-12-24T03:00:00")
    paths = storage.ProgramPaths(tmp_path, "prog", rebuild=True)
    leftover = paths.queue("events") / "prog_20261223T000000_b001.parquet"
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
    leftover = paths.queue("events") / "prog_20261223T000000_b001.parquet"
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


def test_reconstruction_seule_incompatible_avec_rechargement_ou_fenetre() -> None:
    """La reconstruction seule refuse le rechargement complet et la fenêtre manuelle."""
    with pytest.raises(ValueError, match="ne se combine"):
        pipeline.resolve_run_config(None, "ou1", None, None, True, rebuild_processed_only=True)
    with pytest.raises(ValueError, match="ne se combine"):
        pipeline.resolve_run_config(None, "ou1", "2026-11-01", None, False, rebuild_processed_only=True)


NOV, DEC = datetime(2026, 11, 3), datetime(2026, 12, 9)


def _write(df: pl.DataFrame, schema: dict, path: Path) -> None:
    storage.write_parquet_atomic(contracts.enforce_schema(df, schema), path)


def _latest_program(base: Path) -> storage.ProgramPaths:
    """Programme compilé : novembre (e1 actif sur 2 lignes, e2 supprimé, e3), décembre (e4 supprimé).

    Returns
    -------
    storage.ProgramPaths
        Chemins du programme.
    """
    paths = storage.ProgramPaths(base, "prog")

    def events(rows: list[tuple]) -> pl.DataFrame:
        cols = ["event_id", "tracked_entity_id", "enrollment_id", "created_at", "deleted", "data_element_id"]
        df = pl.DataFrame(rows, schema=cols, orient="row")
        return df.with_columns(
            status=pl.lit("ACTIVE"),
            program_id=pl.lit("P"),
            program_stage_id=pl.lit("S1"),
            organisation_unit_id=pl.lit("ou1"),
            occurred_at=pl.col("created_at"),
            updated_at=pl.col("created_at"),
            value=pl.lit("v"),
        )

    nov = [
        ("e1", "t1", "en1", NOV, False, "de1"),
        ("e1", "t1", "en1", NOV, False, "de2"),
        ("e2", "t1", "en1", NOV, True, "de1"),
        ("e3", "t2", "en2", NOV, False, "de1"),
    ]
    _write(events(nov), contracts.RAW_EVENTS_SCHEMA, paths.latest("events") / "2026-11.parquet")
    _write(
        events([("e4", "t1", "en1", DEC, True, "de1")]),
        contracts.RAW_EVENTS_SCHEMA,
        paths.latest("events") / "2026-12.parquet",
    )
    enrollments = pl.DataFrame(
        {
            "enrollment_id": ["en1", "en2"],
            "enrollment_org_unit": ["ou1", "ou1"],
            "enrollment_deleted": [False, False],
        }
    ).with_columns(enrolled_at=pl.lit(NOV), created_at=pl.lit(NOV))
    _write(enrollments, contracts.RAW_ENROLLMENTS_SCHEMA, paths.latest("enrollments") / "2026-11.parquet")
    teis = pl.DataFrame(
        {"tracked_entity_id": ["t1", "t2"], "organisation_unit_id": ["ou1", "ou1"], "Sexe": ["F", None]}
    ).with_columns(created_at=pl.lit(NOV.date()), updated_at=pl.lit(NOV.date()))
    _write(teis, contracts.RAW_TEI_SCHEMA, paths.latest("tracked_entities") / "2026-11.parquet")
    return paths


def _meta() -> pipeline.Metadata:
    stage_de = pl.DataFrame(
        {
            "program_stage_id": ["S1", "S1"],
            "program_stage_name": ["Notif", "Notif"],
            "data_element_id": ["de1", "de2"],
            "data_element_name": ["DE 1", "DE 2"],
            "value_type": ["TEXT", "TEXT"],
            "option_set_id": [None, None],
        },
        schema_overrides={"option_set_id": pl.String},
    )
    return pipeline.Metadata(
        {"P": "prog"}, stage_de, pl.DataFrame({"id": ["ou1"], "level_1_name": ["RDC"]}), {}, set()
    )


@pytest.mark.parametrize("chunk_rows", [1, 100])
def test_reconstruction_seule_depuis_latest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, chunk_rows: int
) -> None:
    """processed/ est réécrit depuis latest/, par morceaux ou non, sans extraction ni filigrane."""
    monkeypatch.setattr(pipeline.config, "REBUILD_CHUNK_ROWS", chunk_rows)
    paths = _latest_program(tmp_path)
    stale = paths.processed() / "2026-12.parquet"
    storage.write_parquet_atomic(pl.DataFrame({"event_id": ["e4"]}), stale)
    leftover = paths.queue("events") / "prog_20261223T000000_b001.parquet"
    leftover.parent.mkdir(parents=True)
    leftover.write_bytes(b"")
    run = _run(tmp_path, rebuild_processed_only=True)

    n_batches, months = pipeline.run_program_steps(
        None, run, _meta(), "P", paths, storage.RunLock(tmp_path, run.run_id), lambda _m: None
    )

    assert (n_batches, months) == (0, ["2026-11", "2026-12"])
    nov = pl.read_parquet(paths.processed() / "2026-11.parquet").sort("event_id", "data_element_id")
    assert nov.select("event_id", "data_element_id").rows() == [("e1", "de1"), ("e1", "de2"), ("e3", "de1")]
    assert nov["Sexe"].to_list() == ["F", "F", None]
    assert nov["level_1_name"].to_list() == ["RDC"] * 3
    assert not set(storage.config.DELETED_FLAGS) & set(nov.columns)
    assert not stale.exists()  # mois sans ligne active : fichier retiré
    assert not paths.staging().exists()
    assert leftover.exists()  # la file n'est pas touchée
    assert storage.read_watermark(tmp_path, "prog") is None


def test_compilation_ne_vide_pas_la_file(tmp_path: Path) -> None:
    """La file reste après la compilation : elle désigne les mois à reconstruire, même après un arrêt."""
    paths = storage.ProgramPaths(tmp_path, "prog")
    events = pl.DataFrame(
        {"event_id": ["e1"], "tracked_entity_id": ["t1"], "enrollment_id": ["en1"], "created_at": [NOV]}
    ).with_columns(
        status=pl.lit("ACTIVE"),
        program_id=pl.lit("P"),
        program_stage_id=pl.lit("S1"),
        organisation_unit_id=pl.lit("ou1"),
        occurred_at=pl.lit(NOV),
        updated_at=pl.lit(NOV),
        deleted=pl.lit(False),
        data_element_id=pl.lit("de1"),
        value=pl.lit("v"),
    )
    batch = paths.queue("events") / "prog_20261224T000000_b001.parquet"
    _write(events, contracts.RAW_EVENTS_SCHEMA, batch)

    pipeline.compile_program(paths, lambda _m: None)
    assert batch.exists()
    assert storage.latest_months(paths) == ["2026-11"]
    assert storage.affected_months(paths) == ["2026-11"]


def _quiet(_msg: str) -> None:
    """Journalisation muette."""


def test_structure_homogene_apres_nouvel_attribut(tmp_path: Path) -> None:
    """Un nouvel attribut TEI fait reconstruire aussi les mois non concernés : même structure partout."""
    paths = _latest_program(tmp_path)
    oct_events = (
        pl.read_parquet(paths.latest("events") / "2026-11.parquet")
        .filter(pl.col("event_id") == "e3")
        .with_columns(event_id=pl.lit("e5"), created_at=pl.lit(datetime(2026, 10, 5)))
    )
    storage.write_parquet_atomic(oct_events, paths.latest("events") / "2026-10.parquet")
    assert pipeline.rebuild_processed(paths, _meta(), storage.latest_months(paths), _quiet) == [
        "2026-10",
        "2026-11",
        "2026-12",
    ]

    # Nouvel attribut renseigné pour t1 seulement : seul novembre est « concerné ».
    tei_file = paths.latest("tracked_entities") / "2026-11.parquet"
    teis = pl.read_parquet(tei_file).with_columns(
        Profession=pl.when(pl.col("tracked_entity_id") == "t1").then(pl.lit("Infirmier"))
    )
    storage.write_parquet_atomic(teis, tei_file)
    rewritten = pipeline.rebuild_processed(paths, _meta(), ["2026-11"], _quiet)

    assert rewritten == ["2026-10", "2026-11"]  # octobre reconstruit pour la structure
    schemas = [pl.read_parquet_schema(f) for f in storage.list_parquet(paths.processed())]
    assert len(schemas) == 2
    assert schemas[0] == schemas[1]
    assert "Profession" in schemas[0]
    # Structure déjà homogène : rien d'autre n'est reconstruit.
    assert pipeline.rebuild_processed(paths, _meta(), ["2026-11"], _quiet) == ["2026-11"]


# --- Scénarios de bout en bout (faux DHIS2) -------------------------------------------------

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
AGE, LIEN = "MVE - Age(ans)", "MVE - Lien épidémiologique"
DEC = "2026-12-03T09:00:00.000"


def _tei(
    uid: str, age: str, extra: dict[str, str] | None = None, updated: str = "2026-11-01T07:00:00.000"
) -> dict:
    attrs = {"MVE-N-Sexe": "F", AGE: age, **(extra or {})}
    return {
        "trackedEntity": uid,
        "orgUnit": "ou1",
        "createdAt": "2026-11-01T07:00:00.000",
        "updatedAt": updated,
        "attributes": [{"displayName": k, "value": v} for k, v in attrs.items()],
    }


def _enrollment(uid: str, deleted: bool = False, updated: str = "2026-11-01T06:00:00.000") -> dict:
    return {
        "enrollment": uid,
        "enrolledAt": "2026-11-01T00:00:00.000",
        "orgUnit": "ou1",
        "createdAt": "2026-11-01T06:00:00.000",
        "updatedAt": updated,
        "deleted": deleted,
    }


class Scenario:
    """Faux programme DHIS2 et lancement des étapes 4 à 8 sur ``tmp_path``.

    Données de départ (novembre sauf e7, e8 créés en décembre) :

    - e1 (t1, en1) : sexe M, température 38 ; e2 (t1, en1) : symptômes FIEV,DIAR ;
    - e3 supprimé ; e4 dont l'enrôlement en3 est supprimé ;
    - e5 (t2) dont l'enrôlement est introuvable ; e6 (t2, en2) sans valeur ;
    - e7 (t2, en2) : sexe F ; e8 (en2) dont la personne est introuvable : température 39.
    """

    def __init__(
        self,
        base: Path,
        fake_api: type[FakeApi],
        fake_tracker: type[FakeTracker],
        event: Callable[..., dict],
    ) -> None:
        self.base = base
        self.event = event
        self.api = fake_api(
            events=[
                event(
                    "e1",
                    "2026-11-05T10:00:00.000",
                    {"de_sexe": "M", "de_temp": "38"},
                    tei="t1",
                    enrollment="en1",
                ),
                event(
                    "e2", "2026-11-05T10:00:00.000", {"de_signes": "FIEV,DIAR"}, tei="t1", enrollment="en1"
                ),
                event(
                    "e3",
                    "2026-11-06T10:00:00.000",
                    {"de_sexe": "F"},
                    tei="t2",
                    enrollment="en2",
                    deleted=True,
                ),
                event("e4", "2026-11-07T10:00:00.000", {"de_sexe": "F"}, tei="t3", enrollment="en3"),
                event("e5", "2026-11-08T10:00:00.000", {"de_temp": "37"}, tei="t2", enrollment="en_absent"),
                event("e6", "2026-11-09T10:00:00.000", None, tei="t2", enrollment="en2"),
                event(
                    "e7", "2026-12-04T10:00:00.000", {"de_sexe": "F"}, tei="t2", enrollment="en2", created=DEC
                ),
                event(
                    "e8",
                    "2026-12-05T10:00:00.000",
                    {"de_temp": "39"},
                    tei="t_absent",
                    enrollment="en2",
                    created=DEC,
                ),
            ],
            enrollments=[_enrollment("en1"), _enrollment("en2"), _enrollment("en3", deleted=True)],
            teis=[_tei("t1", "34"), _tei("t2", "5", {LIEN: "Oui"}), _tei("t3", "60")],
        )
        self.tracker = fake_tracker(self.api)
        de_map, multi = toolbox.build_value_decoder(STAGE_DE, OPTIONS)
        self.meta = pipeline.Metadata({"P": "prog"}, STAGE_DE, ORG_LEVELS, de_map, multi)
        self.paths = storage.ProgramPaths(base, "prog")

    def run(self, day: int, **overrides: object) -> tuple[pl.DataFrame, list[str]]:
        """Lance les étapes d'un programme, run commencé le ``day`` décembre 2026 à minuit (UTC).

        Returns
        -------
        tuple[pl.DataFrame, list[str]]
            Contenu de ``processed/`` (tous les mois) et mois réécrits.
        """
        run = _run(self.base, started_at=datetime(2026, 12, day, tzinfo=UTC), **overrides)
        paths = storage.ProgramPaths(self.base, "prog", rebuild=run.rebuild)
        lock = storage.RunLock(self.base, run.run_id)
        _n, months = pipeline.run_program_steps(self.tracker, run, self.meta, "P", paths, lock, _quiet)
        return storage.read_processed("prog", self.base), months

    def events(self) -> dict[str, dict]:
        """Événements du faux DHIS2 par identifiant (modifiables sur place).

        Returns
        -------
        dict[str, dict]
            ``{event_id: événement}``.
        """
        return {e["event"]: e for e in self.api.events}


@pytest.fixture
def scenario(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fake_api: type[FakeApi],
    fake_tracker: type[FakeTracker],
    event: Callable[..., dict],
) -> Scenario:
    """Scénario de bout en bout, avec petits lots et petites pages (découpage et curseur exercés).

    Returns
    -------
    Scenario
        Le scénario, avant tout run.
    """
    monkeypatch.setattr(config, "MAX_ROWS_PER_BATCH", 4)
    monkeypatch.setattr(config, "PAGE_SIZE", 3)
    return Scenario(tmp_path, fake_api, fake_tracker, event)


def _values(df: pl.DataFrame) -> list[tuple]:
    """Lignes ``(event_id, data_element_id, value, value_norm)`` triées.

    Returns
    -------
    list[tuple]
        Lignes triées.
    """
    cols = ["event_id", "data_element_id", "value", "value_norm"]
    return df.select(cols).sort(cols[:2], nulls_last=True).rows()


def _per_event(df: pl.DataFrame, col: str) -> dict[str, object]:
    """Valeur d'une colonne par événement (identique sur toutes ses lignes).

    Returns
    -------
    dict[str, object]
        ``{event_id: valeur}``.
    """
    per_event = df.group_by("event_id").agg(pl.col(col).unique())
    assert all(len(v) == 1 for v in per_event[col]), f"{col} varie au sein d'un événement"
    return {e: v[0] for e, v in per_event.iter_rows()}


def test_scenario_premier_run(scenario: Scenario) -> None:
    """Premier run : lignes actives décodées et enrichies, supprimés écartés, archive brute complète."""
    out, months = scenario.run(20)

    assert months == ["2026-11", "2026-12"]
    assert _values(out) == [
        ("e1", "de_sexe", "M", "Masculin"),
        ("e1", "de_temp", "38", "38"),
        ("e2", "de_signes", "FIEV,DIAR", "Fièvre, Diarrhée"),  # choix multiple décodé
        ("e5", "de_temp", "37", "37"),
        ("e6", None, None, None),  # événement sans valeur : une ligne vide
        ("e7", "de_sexe", "F", "Féminin"),
        ("e8", "de_temp", "39", "39"),
    ]  # e3 supprimé, e4 (enrôlement supprimé) écartés
    assert _per_event(out, AGE) == {"e1": "34", "e2": "34", "e5": "5", "e6": "5", "e7": "5", "e8": None}
    assert _per_event(out, LIEN) == {
        "e1": None,
        "e2": None,
        "e5": "Oui",
        "e6": "Oui",
        "e7": "Oui",
        "e8": None,
    }
    enrolled = _per_event(out, "enrolled_at")
    assert enrolled.pop("e5") is None  # enrôlement introuvable : ligne gardée, colonnes vides
    assert set(enrolled.values()) == {datetime(2026, 11, 1)}
    assert set(out["level_2_name"]) == {"Nord-Kivu"}
    assert set(out.select("data_element_id", "data_element_name").unique().rows()) == {
        ("de_sexe", "Sexe"),
        ("de_temp", "Température"),
        ("de_signes", "Symptômes"),
        (None, None),
    }
    assert not {"deleted", "enrollment_deleted"} & set(out.columns)

    schemas = {repr(pl.read_parquet_schema(f)) for f in storage.list_parquet(scenario.paths.processed())}
    assert len(schemas) == 1  # même structure pour tous les mois
    assert storage.read_watermark(scenario.base, "prog") == "2026-12-20T00:00:00"
    assert all(not storage.list_parquet(scenario.paths.queue(k)) for k in storage.KINDS)
    latest = storage.scan_monthly(scenario.paths.latest("events")).collect()
    assert latest.filter(pl.col("event_id") == "e3")["deleted"].to_list() == [True]  # supprimé archivé


def test_scenario_incremental(scenario: Scenario) -> None:
    """Incrémental : modification, suppression et ajout d'événements ; personne relue avec ses événements."""
    scenario.run(20)
    changed = "2026-12-21T10:00:00.000"
    events = scenario.events()
    events["e1"].update(updatedAt=changed, dataValues=[{"dataElement": "de_sexe", "value": "F"}])
    events["e2"].update(updatedAt=changed, deleted=True)
    scenario.api.events.append(
        scenario.event("e9", changed, {"de_temp": "40"}, tei="t1", enrollment="en1", created=DEC)
    )
    scenario.api.teis[0] = _tei("t1", "35")  # relue avec e1 et e9

    out, months = scenario.run(22)

    assert months == ["2026-11", "2026-12"]
    assert _values(out) == [
        ("e1", "de_sexe", "F", "Féminin"),  # toutes les anciennes lignes de e1 remplacées
        ("e5", "de_temp", "37", "37"),
        ("e6", None, None, None),
        ("e7", "de_sexe", "F", "Féminin"),
        ("e8", "de_temp", "39", "39"),
        ("e9", "de_temp", "40", "40"),
    ]  # e2 supprimé
    assert _per_event(out, AGE) == {"e1": "35", "e5": "5", "e6": "5", "e7": "5", "e8": None, "e9": "35"}
    sent = [
        params
        for endpoint, params in scenario.api.calls
        if "updatedAfter" in params and endpoint != "tracker/events"
    ]
    assert {p["updatedAfter"] for p in sent} == {"2026-12-20T00:00:00"}  # références modifiées demandées
    assert storage.read_watermark(scenario.base, "prog") == "2026-12-22T00:00:00"


def test_scenario_rechargement_complet(scenario: Scenario) -> None:
    """Rechargement complet : un événement purgé de DHIS2 (sans drapeau) disparaît ; _rebuild/ retiré."""
    scenario.run(20)
    scenario.api.events = [e for e in scenario.api.events if e["event"] != "e8"]

    incremental, _ = scenario.run(21)
    assert "e8" in incremental["event_id"].to_list()  # un purge n'est pas vu en incrémental
    out, months = scenario.run(23, full_refresh=True)

    assert months == ["2026-11", "2026-12"]
    assert sorted(out["event_id"].unique()) == ["e1", "e2", "e5", "e6", "e7"]
    assert not scenario.paths.rebuild_root.exists()
    assert storage.read_watermark(scenario.base, "prog") == "2026-12-23T00:00:00"


def test_scenario_references_modifiees_sans_evenement(scenario: Scenario) -> None:
    """Personne corrigée, enrôlement supprimé, sans modification d'événement : propagés à leurs événements."""
    scenario.run(20)
    touched = "2026-12-21T12:00:00.000"
    scenario.api.teis[1] = _tei("t2", "6", {LIEN: "Oui"}, updated=touched)
    scenario.api.enrollments[0] = _enrollment("en1", deleted=True, updated=touched)

    out, months = scenario.run(22)

    assert months == ["2026-11", "2026-12"]
    assert sorted(out["event_id"].unique()) == ["e5", "e6", "e7", "e8"]  # e1, e2 : enrôlement en1 supprimé
    assert _per_event(out, AGE) == {"e5": "6", "e6": "6", "e7": "6", "e8": None}
    updated = _per_event(out, "updated_at_tei")
    assert {e: updated[e] for e in ("e5", "e6", "e7")} == dict.fromkeys(
        ("e5", "e6", "e7"), date(2026, 12, 21)
    )
