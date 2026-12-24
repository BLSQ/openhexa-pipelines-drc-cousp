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


@pipeline("DHIS2 Tracker Extract MVE v2")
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
def dhis2_tracker_extract_v2(
    dhis_con: DHIS2Connection,
    program_uids: list[str] | None = None,
    org_unit_parent: str = config.ORG_UNIT_PARENT,
    occurred_after: str | None = None,
    occurred_before: str | None = None,
    full_refresh: bool = False,
) -> None:
    """Extrait des programmes tracker DHIS2 en fichiers parquet (bruts et traités)."""
    # 1. Paramètres
    run = resolve_run_config(program_uids, org_unit_parent, occurred_after, occurred_before, full_refresh)

    lock = storage.RunLock(run.base, run.run_id)
    if not lock.acquire():
        current_run.log_warning("Un autre run est en cours (verrou actif) : rien à faire.")
        return
    try:
        # 2. Connexion DHIS2
        tracker = connect_dhis2(dhis_con)
        # 3. Métadonnées
        meta = load_metadata(tracker, run)
        # 4 à 7, programme par programme : un échec n'arrête pas les autres.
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
    """

    program_uids: list[str]
    org_unit_parent: str
    occurred_after: str | None
    occurred_before: str | None
    full_refresh: bool
    started_at: datetime
    base: Path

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

    Returns
    -------
    RunConfig
        Paramètres validés.
    """
    validate_date(occurred_after, "occurred_after")
    validate_date(occurred_before, "occurred_before")
    return RunConfig(
        program_uids=list(dict.fromkeys(program_uids or config.PROGRAMS)),
        org_unit_parent=org_unit_parent or config.ORG_UNIT_PARENT,
        occurred_after=occurred_after or None,
        occurred_before=occurred_before or None,
        full_refresh=full_refresh,
        started_at=datetime.now(UTC),
        base=Path(workspace.files_path) / config.BASE_DIR,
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
    """Étapes 4 à 7 pour un programme : extraction, enrichissement, compilation, filigrane.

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
    """Enchaîne les étapes 4 à 7 d'un programme, chacune nommée pour les erreurs.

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
    with _step("préparation"):
        updated_after = prepare_program(run, paths)
    log(f"Extraction ({program_uid}) — {describe_mode(run, updated_after)}…")
    with _step("extraction"):  # 4
        n_batches = retrieve_program(tracker, run, paths, program_uid, updated_after, lock, log)
    with _step("enrichissement"):  # 5
        months = enrich_program(paths, meta, log)
    with _step("compilation"):  # 6
        compile_program(paths, log)
        if run.rebuild:
            storage.swap_rebuild(paths)
    with _step("filigrane"):  # 7
        if not run.manual_window:
            storage.write_watermark(run.base, paths.program, run.watermark_value)
    return n_batches, months


def prepare_program(run: RunConfig, paths: storage.ProgramPaths) -> str | None:
    """Prépare les dossiers du programme et détermine le point de départ du curseur.

    En rechargement complet, la file ``retrieved/`` et toute reconstruction
    interrompue sont vidées (tout va être ré-extrait). Sinon, les lots restés
    dans ``retrieved/`` après un run interrompu sont conservés : ils seront
    traités en premier.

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
        ``None`` en fenêtre manuelle, en rechargement complet ou à la première
        exécution.
    """
    if run.rebuild:
        for kind in storage.KINDS:
            storage.remove_tree(paths.retrieved(kind))
        storage.remove_tree(run.base / "data" / "_rebuild" / paths.program)
    if run.manual_window or run.full_refresh:
        return None
    return storage.read_watermark(run.base, paths.program)


def describe_mode(run: RunConfig, updated_after: str | None) -> str:
    """Libellé du mode d'extraction pour les logs.

    Parameters
    ----------
    run : RunConfig
        Paramètres du run.
    updated_after : str | None
        Point de départ du curseur.

    Returns
    -------
    str
        Mode lisible.
    """
    if run.manual_window:
        return f"fenêtre manuelle {run.occurred_after or '…'} → {run.occurred_before or '…'}"
    if run.rebuild:
        return "rechargement complet"
    return f"incrémental depuis {updated_after}" if updated_after else "complet (première exécution)"


def retrieve_program(
    tracker: DHIS2,
    run: RunConfig,
    paths: storage.ProgramPaths,
    program_uid: str,
    updated_after: str | None,
    lock: storage.RunLock,
    log: Callable[[str], None],
) -> int:
    """Étape 4 : extrait le programme par lots et écrit chaque lot dans ``retrieved/``.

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
            storage.write_parquet_atomic(typed, paths.retrieved(kind) / name)
        n_events = df_events["event_id"].n_unique()
        log(f"lot {n_batches} : {df_events.height} lignes ({n_events} événements) -> {name}")
        lock.heartbeat()
    if not n_batches:
        log("aucun événement nouveau/modifié.")
    return n_batches


def enrich_program(paths: storage.ProgramPaths, meta: Metadata, log: Callable[[str], None]) -> list[str]:
    """Étape 5 : enrichit chaque lot de ``retrieved/`` et le fusionne dans ``processed/``.

    Chaque lot est décodé et joint avec **ses propres** enrôlements et tracked
    entities (même logique que la v1), écrit en ``_staging/``, puis tous les lots
    sont fusionnés par mois au grain ``event_id`` : lignes supprimées dans DHIS2
    écartées, drapeaux retirés (règle de l'upsert v1).

    Parameters
    ----------
    paths : storage.ProgramPaths
        Chemins du programme.
    meta : Metadata
        Métadonnées du run.
    log : Callable[[str], None]
        Journalisation.

    Returns
    -------
    list[str]
        Mois réécrits dans ``processed/``.
    """
    staging = paths.staging()
    storage.remove_tree(staging)
    for events_file in storage.list_parquet(paths.retrieved("events")):
        df = toolbox.enrich_batch(
            pl.read_parquet(events_file),
            _read_batch(paths, "enrollments", events_file.name),
            _read_batch(paths, "tracked_entities", events_file.name),
            meta.df_stage_de,
            meta.df_org_levels,
            meta.de_options_map,
            meta.multi_de,
        )
        df = contracts.enforce_schema(
            df,
            contracts.PROCESSED_SCHEMA,
            required=contracts.PROCESSED_REQUIRED,
            optional=contracts.FLAGS_SCHEMA,
        )
        storage.write_parquet_atomic(df, staging / events_file.name)
        log(f"enrichi {events_file.name} : {df.height} lignes x {df.width} colonnes")
        del df
    months = storage.merge_into_monthly(
        storage.list_parquet(staging),
        paths.processed(),
        key=config.UPSERT_KEY,
        schema=contracts.PROCESSED_SCHEMA,
        required=contracts.PROCESSED_REQUIRED,
        drop_deleted=True,
        log=log,
    )
    storage.remove_tree(staging)
    return months


def compile_program(paths: storage.ProgramPaths, log: Callable[[str], None]) -> None:
    """Étape 6 : fusionne ``retrieved/`` dans les fichiers mensuels ``compiled/``, puis vide la file.

    Les enregistrements supprimés sont conservés avec leur drapeau (archive de
    l'état brut). Les fichiers de ``retrieved/`` ne sont supprimés qu'une fois
    les trois types compilés.

    Parameters
    ----------
    paths : storage.ProgramPaths
        Chemins du programme.
    log : Callable[[str], None]
        Journalisation.
    """
    done: list[Path] = []
    for kind in storage.KINDS:
        files = storage.list_parquet(paths.retrieved(kind))
        storage.merge_into_monthly(
            files,
            paths.compiled(kind),
            key=storage.RAW_KEYS[kind],
            schema=storage.RAW_SCHEMAS[kind],
            required=storage.RAW_REQUIRED[kind],
            log=log,
        )
        done.extend(files)
    for path in done:
        path.unlink()


def _read_batch(paths: storage.ProgramPaths, kind: str, name: str) -> pl.DataFrame:
    """Lit le fichier d'un lot, ou une table vide typée s'il est absent.

    Parameters
    ----------
    paths : storage.ProgramPaths
        Chemins du programme.
    kind : str
        ``enrollments`` ou ``tracked_entities``.
    name : str
        Nom du fichier de lot.

    Returns
    -------
    pl.DataFrame
        Contenu du lot.
    """
    path = paths.retrieved(kind) / name
    return pl.read_parquet(path) if path.exists() else pl.DataFrame(schema=storage.RAW_SCHEMAS[kind])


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
