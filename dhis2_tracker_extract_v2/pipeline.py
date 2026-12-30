from __future__ import annotations

import resource
import sys
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import config
import contracts
import polars as pl
import storage
import toolbox
from openhexa.sdk import DHIS2Connection, current_run, parameter, pipeline, workspace
from openhexa.sdk.pipelines.parameter import DHIS2Widget
from openhexa.toolbox.dhis2 import DHIS2


@pipeline("DHIS2 Tracker Extract MVE v2", timeout=28800)  # 8 * 3600
@parameter(
    "dhis_con",
    type=DHIS2Connection,
    name="Connexion DHIS2",
    help="Connexion à l'instance tracker MVE",
    required=True,
)
@parameter(
    "program_uids",
    type=str,
    multiple=True,
    name="Programmes tracker",
    help="UID des programmes tracker à extraire (un dossier par programme). "
    "Par défaut : les programmes de config.PROGRAMS.",
    required=False,
)
@parameter(
    "org_unit_parent",
    type=str,
    name="Unité d'organisation racine",
    connection="dhis_con",
    widget=DHIS2Widget.ORG_UNITS,
    help="UID de l'org unit dont on extrait les descendants.",
    default="ymGeqzoPhN3",
    required=False,
)
@parameter(
    "occurred_after",
    type=str,
    name="Événements depuis (YYYY-MM-DD)",
    help="Fenêtre manuelle par date de survenue. Vide = extraction incrémentale "
    "depuis la dernière exécution.",
    required=False,
)
@parameter(
    "occurred_before",
    type=str,
    name="Événements jusqu'à (YYYY-MM-DD)",
    help="Borne supérieure de la fenêtre manuelle (optionnel).",
    required=False,
)
@parameter(
    "full_refresh",
    type=bool,
    name="Rechargement complet",
    help="Ignore le filigrane, ré-extrait tout l'historique et reconstruit les fichiers.",
    default=False,
    required=False,
)
@parameter(
    "rebuild_processed_only",
    type=bool,
    name="Reconstruire processed/ sans extraction",
    help="Reconstruit tous les fichiers de processed/ depuis latest/ (après un changement de "
    "libellés d'options ou de hiérarchie), sans extraire d'événements ni avancer le filigrane.",
    default=False,
    required=False,
)
def dhis2_tracker_extract_v2(
    dhis_con: DHIS2Connection,
    program_uids: list[str] | None = None,
    org_unit_parent: str = config.ORG_UNIT_PARENT,
    occurred_after: str | None = None,
    occurred_before: str | None = None,
    full_refresh: bool = False,
    rebuild_processed_only: bool = False,
) -> None:
    """Extrait des programmes tracker DHIS2 en fichiers parquet (bruts et traités)."""
    # 1. Paramètres
    run = resolve_run_config(
        program_uids, org_unit_parent, occurred_after, occurred_before, full_refresh, rebuild_processed_only
    )

    lock = storage.RunLock(run.base, run.run_id)
    if not lock.acquire():
        current_run.log_warning("Un autre run est en cours (verrou actif) : rien à faire.")
        return
    try:
        # 2. Connexion DHIS2
        tracker = connect_dhis2(dhis_con)
        # 3. Métadonnées
        meta = load_metadata(tracker, run)
        # 4 à 8, programme par programme : un échec n'arrête pas les autres.
        failed = [
            short_name
            for program_uid, short_name in meta.programs.items()
            if not process_program(tracker, run, meta, program_uid, short_name, lock)
        ]
    finally:
        lock.release()
    if failed:
        raise RuntimeError(f"Programme(s) en échec : {', '.join(failed)}.")


@dataclass(frozen=True)
class RunConfig:
    """Paramètres validés d'un run.

    Attributes
    ----------
    program_uids : list[str]
        Programmes à extraire (sans doublon).
    org_unit_parent : str
        Org unit racine.
    occurred_after, occurred_before : str | None
        Fenêtre manuelle par date de survenue.
    full_refresh : bool
        Rechargement complet demandé.
    started_at : datetime
        Début du run (UTC).
    base : Path
        Dossier du pipeline dans les fichiers du workspace.
    rebuild_processed_only : bool
        Reconstruit processed/ depuis latest/, sans extraction ni filigrane.
    """

    program_uids: list[str]
    org_unit_parent: str
    occurred_after: str | None
    occurred_before: str | None
    full_refresh: bool
    started_at: datetime
    base: Path
    rebuild_processed_only: bool = False

    @property
    def manual_window(self) -> bool:
        """Vrai si une fenêtre manuelle (occurred_after/before) est demandée."""
        return bool(self.occurred_after or self.occurred_before)

    @property
    def rebuild(self) -> bool:
        """Vrai pour un rechargement complet (ignoré avec une fenêtre manuelle, comme la v1)."""
        return self.full_refresh and not self.manual_window

    @property
    def run_id(self) -> str:
        """Identifiant triable du run, utilisé dans les noms de fichiers."""
        return self.started_at.strftime("%Y%m%dT%H%M%S")

    @property
    def watermark_value(self) -> str:
        """Début du run au format du filigrane : borne ``updatedBefore`` et futur filigrane."""
        return self.started_at.strftime("%Y-%m-%dT%H:%M:%S")


@dataclass(frozen=True)
class Metadata:
    """Métadonnées DHIS2 partagées par tous les programmes du run.

    Attributes
    ----------
    programs : dict[str, str]
        ``{program_uid: nom court}``.
    df_stage_de : pl.DataFrame
        Catalogue des data elements par stage.
    df_org_levels : pl.DataFrame
        Hiérarchie géographique.
    de_options_map : dict[str, dict[str, str]]
        Table de décodage code -> libellé par data element.
    multi_de : set[str]
        Data elements à choix multiples.
    """

    programs: dict[str, str]
    df_stage_de: pl.DataFrame
    df_org_levels: pl.DataFrame
    de_options_map: dict[str, dict[str, str]]
    multi_de: set[str]


class StepError(Exception):
    """Erreur survenue pendant une étape nommée du traitement d'un programme."""

    def __init__(self, step: str) -> None:
        super().__init__(step)
        self.step = step


@contextmanager
def _step(name: str) -> Generator[None]:
    """Rattache toute erreur levée dans le bloc au nom de l'étape.

    Parameters
    ----------
    name : str
        Nom de l'étape (pour le message d'erreur).

    Yields
    ------
    None
        Rien : sert de bloc ``with``.

    Raises
    ------
    StepError
        Pour toute erreur du bloc (cause d'origine en ``__cause__``).
    """
    try:
        yield
    except Exception as exc:
        raise StepError(name) from exc


def resolve_run_config(
    program_uids: list[str] | None,
    org_unit_parent: str,
    occurred_after: str | None,
    occurred_before: str | None,
    full_refresh: bool,
    rebuild_processed_only: bool = False,
) -> RunConfig:
    """Étape 1 : valide les paramètres et fixe le début du run.

    Parameters
    ----------
    program_uids : list[str] | None
        UID demandés ; vide = ``config.PROGRAMS``.
    org_unit_parent : str
        Org unit racine.
    occurred_after, occurred_before : str | None
        Fenêtre manuelle (``YYYY-MM-DD``).
    full_refresh : bool
        Rechargement complet.
    rebuild_processed_only : bool, optional
        Reconstruction de processed/ seule (sans extraction).

    Returns
    -------
    RunConfig
        Paramètres validés.

    Raises
    ------
    ValueError
        Si une date est mal formée, ou si la reconstruction seule est combinée
        avec un rechargement complet ou une fenêtre manuelle.
    """
    validate_date(occurred_after, "occurred_after")
    validate_date(occurred_before, "occurred_before")
    if rebuild_processed_only and (full_refresh or occurred_after or occurred_before):
        raise ValueError(
            "« Reconstruire processed/ sans extraction » ne se combine ni avec le rechargement "
            "complet ni avec une fenêtre manuelle."
        )
    return RunConfig(
        program_uids=list(dict.fromkeys(program_uids or config.PROGRAMS)),
        org_unit_parent=org_unit_parent or config.ORG_UNIT_PARENT,
        occurred_after=occurred_after or None,
        occurred_before=occurred_before or None,
        full_refresh=full_refresh,
        started_at=datetime.now(UTC),
        base=Path(workspace.files_path) / config.BASE_DIR,
        rebuild_processed_only=rebuild_processed_only,
    )


def connect_dhis2(dhis_con: DHIS2Connection) -> DHIS2:
    """Étape 2 : ouvre le client DHIS2 et vérifie la version de l'instance.

    Parameters
    ----------
    dhis_con : DHIS2Connection
        Connexion OpenHexa.

    Returns
    -------
    DHIS2
        Client authentifié.
    """
    tracker = DHIS2(dhis_con)
    current_run.log_info(f"Instance DHIS2 {toolbox.check_dhis2_version(tracker)}")
    return tracker


def load_metadata(tracker: DHIS2, run: RunConfig) -> Metadata:
    """Étape 3 : charge les métadonnées et les écrit dans ``metadata/`` (écrasées).

    Parameters
    ----------
    tracker : DHIS2
        Client authentifié.
    run : RunConfig
        Paramètres du run.

    Returns
    -------
    Metadata
        Métadonnées partagées par les programmes.
    """
    log_step("Chargement des métadonnées (programmes, data elements, options, géo)…")
    programs = toolbox.get_programs(tracker, run.program_uids)
    df_stage_de = toolbox.get_program_stage_data_elements(tracker, run.program_uids)
    df_options = toolbox.get_option_sets(tracker)
    df_org_levels = toolbox.get_org_unit_levels(tracker)
    de_options_map, multi_de = toolbox.build_value_decoder(df_stage_de, df_options)

    folder = run.base / "metadata"
    df_programs = pl.DataFrame(
        {"program_uid": list(programs), "short_name": list(programs.values())},
        schema={"program_uid": pl.String, "short_name": pl.String},
    )
    for name, df in (
        ("programs", df_programs),
        ("stage_data_elements", df_stage_de),
        ("option_sets", df_options),
        ("org_unit_levels", df_org_levels),
    ):
        storage.write_parquet_atomic(df, folder / f"{name}.parquet")
    log_step(f"Métadonnées : {df_stage_de.height} data elements, {df_org_levels.height} org units")
    return Metadata(programs, df_stage_de, df_org_levels, de_options_map, multi_de)


def process_program(
    tracker: DHIS2,
    run: RunConfig,
    meta: Metadata,
    program_uid: str,
    short_name: str,
    lock: storage.RunLock,
) -> bool:
    """Étapes 4 à 8 pour un programme : extraction, compilation, traitement, filigrane.

    Parameters
    ----------
    tracker : DHIS2
        Client authentifié.
    run : RunConfig
        Paramètres du run.
    meta : Metadata
        Métadonnées du run.
    program_uid : str
        UID du programme.
    short_name : str
        Nom court du programme (dossiers, fichiers, filigrane).
    lock : storage.RunLock
        Verrou du run (battement après chaque lot).

    Returns
    -------
    bool
        Vrai si le programme a été traité sans erreur.
    """

    def log(msg: str) -> None:
        log_step(f"{short_name} : {msg}")

    paths = storage.ProgramPaths(run.base, short_name, rebuild=run.rebuild)
    try:
        n_batches, months = run_program_steps(tracker, run, meta, program_uid, paths, lock, log)
    except StepError as exc:
        cause = exc.__cause__
        current_run.log_error(
            f"{short_name} : échec pendant l'étape « {exc.step} » — "
            f"{type(cause).__name__}: {str(cause)[:500]}"
        )
        return False
    log(f"{n_batches} lot(s) extrait(s) ; mois traités : {', '.join(months) or 'aucun'}")
    return True


def run_program_steps(
    tracker: DHIS2,
    run: RunConfig,
    meta: Metadata,
    program_uid: str,
    paths: storage.ProgramPaths,
    lock: storage.RunLock,
    log: Callable[[str], None],
) -> tuple[int, list[str]]:
    """Enchaîne les étapes 4 à 8 d'un programme, chacune nommée pour les erreurs.

    4 extraction des événements (et de leurs références) -> ``_queue/`` ;
    4b références modifiées depuis le filigrane (incrémental seulement) ;
    5 compilation ``_queue/`` -> ``latest/`` ; 6 reconstruction des mois
    concernés de ``processed/`` depuis ``latest/`` ; 7 échange du rechargement
    complet et vidage de la file ; 8 filigrane. En reconstruction seule : 6.

    Parameters
    ----------
    tracker : DHIS2
        Client authentifié.
    run : RunConfig
        Paramètres du run.
    meta : Metadata
        Métadonnées du run.
    program_uid : str
        UID du programme.
    paths : storage.ProgramPaths
        Chemins du programme.
    lock : storage.RunLock
        Verrou du run.
    log : Callable[[str], None]
        Journalisation.

    Returns
    -------
    tuple[int, list[str]]
        Nombre de lots extraits et mois réécrits dans ``processed/``.
    """
    if run.rebuild_processed_only:
        log("Reconstruction de processed/ depuis latest/ (sans extraction)…")
        with _step("traitement"):  # 6
            months = rebuild_processed(paths, meta, storage.latest_months(paths), log, lock)
        return 0, months
    with _step("préparation"):
        updated_after = prepare_program(run, paths)
    log(f"Extraction ({program_uid}) — {describe_mode(run, updated_after, paths)}…")
    with _step("extraction"):  # 4
        n_batches = retrieve_program(tracker, run, paths, program_uid, updated_after, lock, log)
    with _step("références modifiées"):  # 4b
        if updated_after:
            retrieve_updated_references(tracker, run, paths, program_uid, updated_after, lock, log)
    with _step("compilation"):  # 5
        compile_program(paths, log)
    with _step("traitement"):  # 6
        months = storage.latest_months(paths) if run.rebuild else storage.affected_months(paths)
        months = rebuild_processed(paths, meta, months, log, lock)
    with _step("finalisation"):  # 7
        if run.rebuild:
            storage.swap_rebuild(paths)
        storage.clear_queue(paths)
    with _step("filigrane"):  # 8
        if not run.manual_window:
            storage.write_watermark(run.base, paths.program, run.watermark_value)
    return n_batches, months


def prepare_program(run: RunConfig, paths: storage.ProgramPaths) -> str | None:
    """Prépare les dossiers du programme et détermine le point de départ du curseur.

    En rechargement complet, la file ``_queue/`` et toute reconstruction
    interrompue sont vidées (tout va être ré-extrait). Sinon, les lots restés
    dans ``_queue/`` après un run interrompu sont conservés : ils seront
    traités en premier.

    Garde-fou : si ``latest/<programme>/events`` est vide (dossiers supprimés,
    nouvelle arborescence), le filigrane est ignoré et tout l'historique est
    extrait. Sinon un run incrémental reconstruirait les mois touchés de
    ``processed/`` à partir d'un ``latest/`` presque vide, et y perdrait leur
    historique.

    Parameters
    ----------
    run : RunConfig
        Paramètres du run.
    paths : storage.ProgramPaths
        Chemins du programme.

    Returns
    -------
    str | None
        Valeur ``updatedAfter`` de départ : le filigrane en mode incrémental,
        ``None`` en fenêtre manuelle, en rechargement complet, à la première
        exécution ou si ``latest/`` est vide.
    """
    if run.rebuild:
        for kind in storage.KINDS:
            storage.remove_tree(paths.queue(kind))
        storage.remove_tree(paths.rebuild_root)
    if run.manual_window or run.full_refresh or not storage.latest_months(paths):
        return None
    return storage.read_watermark(run.base, paths.program)


def describe_mode(
    run: RunConfig, updated_after: str | None, paths: storage.ProgramPaths | None = None
) -> str:
    """Libellé du mode d'extraction pour les logs.

    Parameters
    ----------
    run : RunConfig
        Paramètres du run.
    updated_after : str | None
        Point de départ du curseur.
    paths : storage.ProgramPaths, optional
        Chemins du programme (pour signaler un filigrane ignoré, ``latest/`` vide).

    Returns
    -------
    str
        Mode lisible.
    """
    if run.manual_window:
        return f"fenêtre manuelle {run.occurred_after or '…'} → {run.occurred_before or '…'}"
    if run.rebuild:
        return "rechargement complet"
    if updated_after:
        return f"incrémental depuis {updated_after}"
    if paths is not None and storage.read_watermark(run.base, paths.program):
        return "complet (latest/ vide : filigrane ignoré)"
    return "complet (première exécution)"


def retrieve_program(
    tracker: DHIS2,
    run: RunConfig,
    paths: storage.ProgramPaths,
    program_uid: str,
    updated_after: str | None,
    lock: storage.RunLock,
    log: Callable[[str], None],
) -> int:
    """Étape 4 : extrait le programme par lots et écrit chaque lot dans ``_queue/``.

    Chaque lot (au plus ~``config.MAX_ROWS_PER_BATCH`` points de données) donne
    trois fichiers de même nom : événements, enrôlements et tracked entities
    référencés. Le lot est libéré avant le suivant.

    Parameters
    ----------
    tracker : DHIS2
        Client authentifié.
    run : RunConfig
        Paramètres du run.
    paths : storage.ProgramPaths
        Chemins du programme.
    program_uid : str
        UID du programme.
    updated_after : str | None
        Point de départ du curseur (filigrane).
    lock : storage.RunLock
        Verrou du run (battement après chaque lot).
    log : Callable[[str], None]
        Journalisation.

    Returns
    -------
    int
        Nombre de lots écrits.
    """
    batches = toolbox.iter_event_batches(
        tracker,
        program_uid,
        org_unit_parent=run.org_unit_parent,
        occurred_after=run.occurred_after,
        occurred_before=run.occurred_before,
        updated_after=updated_after,
        updated_before=run.watermark_value,
        max_rows=config.MAX_ROWS_PER_BATCH,
        page_size=config.PAGE_SIZE,
        log=log,
    )
    n_batches = 0
    for n_batches, df_events in enumerate(batches, start=1):
        df_enrollments, df_tei = toolbox.fetch_references(
            tracker, program_uid, df_events, run.org_unit_parent, log=log
        )
        name = storage.batch_file_name(paths.program, run.run_id, n_batches)
        frames = {"events": df_events, "enrollments": df_enrollments, "tracked_entities": df_tei}
        for kind, frame in frames.items():
            schema, required = storage.RAW_SCHEMAS[kind], storage.RAW_REQUIRED[kind]
            typed = contracts.enforce_schema(frame, schema, required=required)
            storage.write_parquet_atomic(typed, paths.queue(kind) / name)
        n_events = df_events["event_id"].n_unique()
        log(f"lot {n_batches} : {df_events.height} lignes ({n_events} événements) -> {name}")
        lock.heartbeat()
    if not n_batches:
        log("aucun événement nouveau/modifié.")
    return n_batches


def retrieve_updated_references(
    tracker: DHIS2,
    run: RunConfig,
    paths: storage.ProgramPaths,
    program_uid: str,
    updated_after: str,
    lock: storage.RunLock,
    log: Callable[[str], None],
) -> None:
    """Étape 4b : met en file les enrôlements et tracked entities modifiés depuis le filigrane.

    Une correction d'attribut TEI ou un enrôlement clôturé/supprimé sans
    modification d'événement n'est pas vu par l'extraction des événements :
    ces références rejoignent ``_queue/`` (lot ``r001``, fusionné après les
    lots ``b…`` du run) et désignent, à l'étape 6, les mois à reconstruire.

    Parameters
    ----------
    tracker : DHIS2
        Client authentifié.
    run : RunConfig
        Paramètres du run.
    paths : storage.ProgramPaths
        Chemins du programme.
    program_uid : str
        UID du programme.
    updated_after : str
        Filigrane du programme.
    lock : storage.RunLock
        Verrou du run (battement après l'écriture).
    log : Callable[[str], None]
        Journalisation.
    """
    df_enrollments, df_tei = toolbox.fetch_updated_references(
        tracker, program_uid, updated_after, org_unit_parent=run.org_unit_parent, log=log
    )
    name = storage.batch_file_name(paths.program, run.run_id, 1, prefix="r")
    for kind, frame in (("enrollments", df_enrollments), ("tracked_entities", df_tei)):
        if frame.is_empty():
            continue
        schema, required = storage.RAW_SCHEMAS[kind], storage.RAW_REQUIRED[kind]
        typed = contracts.enforce_schema(frame, schema, required=required)
        storage.write_parquet_atomic(typed, paths.queue(kind) / name)
    lock.heartbeat()


def compile_program(paths: storage.ProgramPaths, log: Callable[[str], None]) -> None:
    """Étape 5 : fusionne ``_queue/`` dans les fichiers mensuels ``latest/``.

    Les enregistrements supprimés sont conservés avec leur drapeau (archive de
    l'état brut). La file n'est **pas** vidée ici : elle désigne les mois à
    reconstruire (étape 6) et n'est vidée qu'une fois ``processed/`` à jour.
    Un run interrompu entre-temps la refusionne au run suivant (même résultat).

    Parameters
    ----------
    paths : storage.ProgramPaths
        Chemins du programme.
    log : Callable[[str], None]
        Journalisation.
    """
    for kind in storage.KINDS:
        storage.merge_into_monthly(
            storage.list_parquet(paths.queue(kind)),
            paths.latest(kind),
            key=storage.RAW_KEYS[kind],
            schema=storage.RAW_SCHEMAS[kind],
            required=storage.RAW_REQUIRED[kind],
            log=log,
        )


def rebuild_processed(
    paths: storage.ProgramPaths,
    meta: Metadata,
    months: list[str],
    log: Callable[[str], None],
    lock: storage.RunLock | None = None,
) -> list[str]:
    """Étape 6 : reconstruit des mois de ``processed/`` depuis ``latest/``.

    Enrôlements et tracked entities sont chargés **une fois** (tous les mois de
    ``latest/``) puis joints à chaque mois d'événements : chaque ligne porte
    la dernière version connue de ses références, même si l'événement n'a pas
    changé. Tous les mois portent donc toutes les colonnes d'attributs.

    **Structure homogène** : après les mois demandés, la structure (colonnes et
    types) d'un mois reconstruit sert de référence ; tout autre mois de
    ``processed/`` dont la structure diffère (nouvel attribut, nouveau niveau
    géographique) est reconstruit à son tour. Tous les
    fichiers mensuels gardent ainsi la même structure d'un run à l'autre.

    Parameters
    ----------
    paths : storage.ProgramPaths
        Chemins du programme.
    meta : Metadata
        Métadonnées du run.
    months : list[str]
        Mois à reconstruire (``AAAA-MM`` ou ``unknown``).
    log : Callable[[str], None]
        Journalisation.
    lock : storage.RunLock, optional
        Verrou du run (battement après chaque mois).

    Returns
    -------
    list[str]
        Mois réécrits, y compris ceux reconstruits pour homogénéiser la structure.
    """
    if not months:
        log("aucun mois à reconstruire.")
        return []
    enrollments = _load_references(paths, "enrollments")
    tracked_entities = _load_references(paths, "tracked_entities")
    log(
        f"{len(months)} mois à reconstruire ; références : {enrollments.height} enrôlements, "
        f"{tracked_entities.height} tracked entities"
    )
    storage.remove_tree(paths.staging())

    def rebuild(batch: list[str]) -> None:
        for month in batch:
            n_rows = _rebuild_month(paths, month, enrollments, tracked_entities, meta)
            log(f"processed/{month} : {n_rows} lignes")
            if lock is not None:
                lock.heartbeat()

    rebuild(months)
    stale = _months_with_other_structure(paths, months)
    if stale:
        log(f"structure modifiée : {len(stale)} autre(s) mois reconstruit(s) pour garder la même structure")
        rebuild(stale)
    storage.remove_tree(paths.staging())
    return sorted([*months, *stale])


def _months_with_other_structure(paths: storage.ProgramPaths, rebuilt: list[str]) -> list[str]:
    """Mois de ``processed/`` non reconstruits dont la structure diffère des mois reconstruits.

    Parameters
    ----------
    paths : storage.ProgramPaths
        Chemins du programme.
    rebuilt : list[str]
        Mois qui viennent d'être reconstruits.

    Returns
    -------
    list[str]
        Mois à reconstruire pour homogénéiser la structure (colonnes et types).
    """
    folder = paths.processed()
    reference = next(
        (
            pl.read_parquet_schema(folder / f"{m}.parquet")
            for m in rebuilt
            if (folder / f"{m}.parquet").exists()
        ),
        None,
    )
    if reference is None:
        return []
    others = [f for f in storage.list_parquet(folder) if f.stem not in rebuilt]
    return [f.stem for f in others if pl.read_parquet_schema(f) != reference]


def _load_references(paths: storage.ProgramPaths, kind: str) -> pl.DataFrame:
    """Charge tous les mois de ``latest/<kind>`` en une table (une ligne par clé).

    Parameters
    ----------
    paths : storage.ProgramPaths
        Chemins du programme.
    kind : str
        ``enrollments`` ou ``tracked_entities``.

    Returns
    -------
    pl.DataFrame
        Références, ou table vide typée si aucun fichier.
    """
    lf = storage.scan_monthly(paths.latest(kind))
    if lf is None:
        return pl.DataFrame(schema=storage.RAW_SCHEMAS[kind])
    # Garde-fou : une clé en double démultiplierait les lignes à la jointure.
    return lf.collect().unique(subset=storage.RAW_KEYS[kind], keep="first")


def _rebuild_month(
    paths: storage.ProgramPaths,
    month: str,
    enrollments: pl.DataFrame,
    tracked_entities: pl.DataFrame,
    meta: Metadata,
) -> int:
    """Réécrit un mois de ``processed/`` à partir du même mois de ``latest/events``.

    Par morceaux de ``config.REBUILD_CHUNK_ROWS`` lignes : chaque morceau est
    décodé et joint (fonctions v1 inchangées), privé des lignes supprimées et
    des drapeaux (règle de l'upsert v1), écrit en ``_staging/``, puis les
    morceaux sont réunis en flux dans le fichier mensuel. Un mois sans ligne
    active supprime le fichier.

    Parameters
    ----------
    paths : storage.ProgramPaths
        Chemins du programme.
    month : str
        Mois (``AAAA-MM`` ou ``unknown``).
    enrollments : pl.DataFrame
        Tous les enrôlements compilés.
    tracked_entities : pl.DataFrame
        Tous les tracked entities compilés.
    meta : Metadata
        Métadonnées du run.

    Returns
    -------
    int
        Nombre de lignes écrites.
    """
    source = paths.latest("events") / f"{month}.parquet"
    target = paths.processed() / f"{month}.parquet"
    events = pl.read_parquet(source) if source.exists() else pl.DataFrame(schema=contracts.RAW_EVENTS_SCHEMA)
    parts: list[Path] = []
    n_rows = 0
    for offset in range(0, events.height, config.REBUILD_CHUNK_ROWS):
        df = toolbox.enrich_batch(
            events.slice(offset, config.REBUILD_CHUNK_ROWS),
            enrollments,
            tracked_entities,
            meta.df_stage_de,
            meta.df_org_levels,
            meta.de_options_map,
            meta.multi_de,
        )
        df = df.filter(storage.active_rows(df.columns)).drop(config.DELETED_FLAGS, strict=False)
        if df.is_empty():
            continue
        df = contracts.enforce_schema(df, contracts.PROCESSED_SCHEMA, required=contracts.PROCESSED_REQUIRED)
        part = paths.staging() / month / f"{len(parts):04d}.parquet"
        storage.write_parquet_atomic(df, part)
        parts.append(part)
        n_rows += df.height
        del df
    del events
    if parts:
        storage.write_parts_atomic(parts, target)
    else:
        target.unlink(missing_ok=True)
    return n_rows


def memory_mb() -> tuple[float, float]:
    """Mémoire du processus : résidente actuelle et pic, en Mo.

    La valeur courante vient de ``/proc/self/statm`` (Linux, cas des pods
    OpenHexa) ; ailleurs, on retombe sur le pic.

    Returns
    -------
    tuple[float, float]
        ``(rss_mb, peak_mb)``.
    """
    peak_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # ru_maxrss est en octets sous macOS, en Ko sous Linux.
    peak = peak_kb / 1024 / (1024 if sys.platform == "darwin" else 1)
    try:
        resident_pages = int(Path("/proc/self/statm").read_text(encoding="ascii").split()[1])
        rss = resident_pages * resource.getpagesize() / 1024**2
    except OSError:
        rss = peak
    return rss, peak


def log_step(msg: str) -> None:
    """Journalise une étape avec la mémoire courante et le pic du processus.

    En cas d'arrêt brutal (dépassement de la limite mémoire du pod, qui ne
    laisse aucune trace Python), le dernier message situe l'étape et la mémoire
    atteinte.

    Parameters
    ----------
    msg : str
        Message d'étape.
    """
    rss, peak = memory_mb()
    current_run.log_info(f"{msg} [RAM {rss:.0f} Mo, pic {peak:.0f} Mo]")


def validate_date(value: str | None, name: str) -> None:
    """Valide le format ``YYYY-MM-DD`` d'un paramètre date optionnel.

    Parameters
    ----------
    value : str | None
        Valeur à valider ; ``None`` est accepté (paramètre absent).
    name : str
        Nom du paramètre, pour le message d'erreur.

    Raises
    ------
    ValueError
        Si ``value`` est non nul et n'est pas une date ``YYYY-MM-DD`` valide.
    """
    if value:
        try:
            datetime.strptime(value, "%Y-%m-%d")
        except ValueError as exc:
            raise ValueError(f"{name} doit être au format YYYY-MM-DD (reçu : {value!r}).") from exc


if __name__ == "__main__":
    dhis2_tracker_extract_v2()
