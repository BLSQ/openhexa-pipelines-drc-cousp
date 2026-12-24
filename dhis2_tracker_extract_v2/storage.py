"""Stockage fichiers du pipeline : chemins, fusion mensuelle, filigrane, verrou.

Arborescence (sous ``workspace.files_path / config.BASE_DIR``) ::

    metadata/<nom>.parquet                         écrasés à chaque run
    state/watermarks.json                          {programme: début du dernier run réussi}
    state/run.lock                                 verrou avec battement
    data/raw/<programme>/<kind>/retrieved/*.parquet  file d'attente (un fichier par lot)
    data/raw/<programme>/<kind>/compiled/<AAAA-MM>.parquet
    data/processed/<programme>/<AAAA-MM>.parquet
    data/_rebuild/<programme>/...                  rechargement complet en cours

``kind`` vaut ``events``, ``enrollments`` ou ``tracked_entities``. Les fichiers
mensuels sont partitionnés par **mois de** ``created_at`` (jamais modifié par
DHIS2) : un enregistrement reste toujours dans le même fichier.
"""

from __future__ import annotations

import json
import shutil
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import config
import contracts
import polars as pl

KINDS = ("events", "enrollments", "tracked_entities")

# Clé d'unicité et schéma contractuel des fichiers bruts, par type.
RAW_KEYS = {"events": "event_id", "enrollments": "enrollment_id", "tracked_entities": "tracked_entity_id"}
RAW_SCHEMAS = {
    "events": contracts.RAW_EVENTS_SCHEMA,
    "enrollments": contracts.RAW_ENROLLMENTS_SCHEMA,
    "tracked_entities": contracts.RAW_TEI_SCHEMA,
}
# Colonnes obligatoires : un lot sans tracked entity ne porte que ses deux
# colonnes d'identification (les dates sont alors ajoutées vides).
RAW_REQUIRED = {
    "events": set(contracts.RAW_EVENTS_SCHEMA),
    "enrollments": set(contracts.RAW_ENROLLMENTS_SCHEMA),
    "tracked_entities": {"tracked_entity_id", "organisation_unit_id"},
}

MONTH_COL = "created_at"
UNKNOWN_MONTH = "unknown"


@dataclass(frozen=True)
class ProgramPaths:
    """Dossiers d'un programme.

    Attributes
    ----------
    base : Path
        Dossier du pipeline (``workspace.files_path / config.BASE_DIR``).
    program : str
        Nom court du programme.
    rebuild : bool
        Vrai pendant un rechargement complet : ``compiled/`` et ``processed/``
        pointent vers ``data/_rebuild/<programme>/`` (``retrieved/`` reste la
        file d'attente habituelle).
    """

    base: Path
    program: str
    rebuild: bool = False

    @property
    def _live_root(self) -> Path:
        return self.base / "data"

    @property
    def _rebuild_root(self) -> Path:
        return self.base / "data" / "_rebuild" / self.program

    @property
    def _root(self) -> Path:
        return self._rebuild_root if self.rebuild else self._live_root

    def retrieved(self, kind: str) -> Path:
        """Dossier des lots extraits en attente.

        Parameters
        ----------
        kind : str
            ``events``, ``enrollments`` ou ``tracked_entities``.

        Returns
        -------
        Path
            Le dossier ``retrieved/``.
        """
        return self._live_root / "raw" / self.program / kind / "retrieved"

    def compiled(self, kind: str) -> Path:
        """Dossier des fichiers bruts mensuels.

        Parameters
        ----------
        kind : str
            ``events``, ``enrollments`` ou ``tracked_entities``.

        Returns
        -------
        Path
            Le dossier ``compiled/`` (version reconstruite pendant un rechargement).
        """
        return self._root / "raw" / self.program / kind / "compiled"

    def processed(self) -> Path:
        """Dossier des fichiers traités mensuels.

        Returns
        -------
        Path
            Le dossier ``processed/<programme>/`` (version reconstruite pendant
            un rechargement).
        """
        return self._root / "processed" / self.program

    def staging(self) -> Path:
        """Dossier temporaire des lots enrichis avant fusion.

        Returns
        -------
        Path
            Le dossier ``_staging/`` du dossier traité.
        """
        return self.processed() / "_staging"


def batch_file_name(program: str, run_id: str, batch_no: int) -> str:
    """Nom d'un fichier de lot, triable par run puis par numéro de lot.

    Parameters
    ----------
    program : str
        Nom court du programme.
    run_id : str
        Début du run (``AAAAMMJJTHHMMSS``).
    batch_no : int
        Numéro du lot dans le run.

    Returns
    -------
    str
        Par exemple ``mve_notification_20261224T060012_b001.parquet``.
    """
    return f"{program}_{run_id}_b{batch_no:03d}.parquet"


def list_parquet(folder: Path) -> list[Path]:
    """Fichiers parquet d'un dossier (non récursif), triés par nom.

    Parameters
    ----------
    folder : Path
        Dossier à lister ; absent = liste vide.

    Returns
    -------
    list[Path]
        Fichiers ``*.parquet`` triés.
    """
    return sorted(folder.glob("*.parquet")) if folder.exists() else []


def write_parquet_atomic(df: pl.DataFrame, path: Path) -> None:
    """Écrit un parquet via un fichier temporaire puis un renommage.

    Parameters
    ----------
    df : pl.DataFrame
        Table à écrire.
    path : Path
        Fichier cible (dossier créé au besoin).
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    df.write_parquet(tmp)
    Path(tmp).replace(path)


def remove_tree(folder: Path) -> None:
    """Supprime un dossier et son contenu s'il existe.

    Parameters
    ----------
    folder : Path
        Dossier à supprimer.
    """
    if folder.exists():
        shutil.rmtree(folder)


def _month_expr(col: str) -> pl.Expr:
    """Mois ``AAAA-MM`` d'une colonne date/horodatage, ``unknown`` si nul.

    Parameters
    ----------
    col : str
        Colonne ``Date`` ou ``Datetime``.

    Returns
    -------
    pl.Expr
        Expression texte du mois.
    """
    return pl.col(col).dt.strftime("%Y-%m").fill_null(UNKNOWN_MONTH)


def _active_rows(columns: Collection[str]) -> pl.Expr:
    """Lignes actives : ni événement ni enrôlement supprimé (nul = faux).

    Même règle que l'upsert de la v1 (``NOT (COALESCE(deleted, FALSE) OR
    COALESCE(enrollment_deleted, FALSE))``).

    Parameters
    ----------
    columns : Collection[str]
        Colonnes présentes (les drapeaux absents sont ignorés).

    Returns
    -------
    pl.Expr
        Expression booléenne.
    """
    flags = [pl.col(f).fill_null(False) for f in config.DELETED_FLAGS if f in columns]
    return ~pl.any_horizontal(flags) if flags else pl.lit(True)


def merge_into_monthly(
    files: list[Path],
    target_dir: Path,
    key: str,
    schema: Mapping[str, pl.DataType],
    required: Collection[str] | None = None,
    drop_deleted: bool = False,
    log: Callable[[str], None] | None = None,
) -> list[str]:
    """Fusionne des lots dans des fichiers mensuels, par clé (upsert).

    1. Chaque lot est réparti par mois de ``created_at`` dans un dossier
       temporaire ``_spool/<mois>/`` (un lot en mémoire à la fois).
    2. Pour chaque mois (un mois en mémoire à la fois) : on garde, par ``key``,
       **toutes les lignes du lot le plus récent** (ordre de ``files``) ; on
       retire du fichier mensuel existant toutes les lignes de ces clés ; avec
       ``drop_deleted``, les lignes supprimées dans DHIS2 sont écartées et les
       drapeaux retirés (règle de l'upsert v1) ; puis le mois est réécrit.

    Parameters
    ----------
    files : list[Path]
        Lots à fusionner, du plus ancien au plus récent.
    target_dir : Path
        Dossier des fichiers mensuels.
    key : str
        Clé d'unicité (``event_id``…).
    schema : Mapping[str, pl.DataType]
        Contrat des colonnes de base (cf. :mod:`contracts`).
    required : Collection[str], optional
        Colonnes de base obligatoires (défaut : toutes).
    drop_deleted : bool, optional
        Écarte les lignes supprimées et les drapeaux (fichiers traités).
    log : Callable[[str], None], optional
        Journalise chaque mois écrit.

    Returns
    -------
    list[str]
        Mois réécrits (``AAAA-MM`` ou ``unknown``).
    """
    if not files:
        return []
    spool = target_dir / "_spool"
    remove_tree(spool)
    for idx, path in enumerate(files):
        df = pl.read_parquet(path).with_columns(
            pl.lit(idx).alias("_file_idx"), _month_expr(MONTH_COL).alias("_month")
        )
        for (month,), part in df.partition_by("_month", as_dict=True).items():
            dest = spool / month / f"{idx:06d}.parquet"
            dest.parent.mkdir(parents=True, exist_ok=True)
            part.write_parquet(dest)
        del df

    months = sorted(p.name for p in spool.iterdir() if p.is_dir())
    flags_schema = {} if drop_deleted else contracts.FLAGS_SCHEMA
    for month in months:
        new = pl.concat([pl.read_parquet(p) for p in list_parquet(spool / month)], how="diagonal_relaxed")
        new = new.filter(pl.col("_file_idx") == pl.col("_file_idx").max().over(key))
        target = target_dir / f"{month}.parquet"
        parts = []
        if target.exists():
            parts.append(pl.read_parquet(target).filter(~pl.col(key).is_in(new[key].unique().implode())))
        if drop_deleted:
            new = new.filter(_active_rows(new.columns)).drop(config.DELETED_FLAGS, strict=False)
        parts.append(new.drop("_file_idx", "_month"))
        out = pl.concat(parts, how="diagonal_relaxed")
        if out.is_empty():
            target.unlink(missing_ok=True)
        else:
            out = contracts.enforce_schema(out, schema, required=required, optional=flags_schema)
            write_parquet_atomic(out, target)
        if log:
            log(f"{target_dir.name}/{month} : {out.height} lignes")
        del new, parts, out
    remove_tree(spool)
    return months


def scan_monthly(folder: Path) -> pl.LazyFrame | None:
    """Lit les fichiers mensuels d'un dossier comme une seule table (paresseuse).

    Les fichiers anciens n'ont pas les colonnes apparues depuis : elles y sont
    nulles (concaténation diagonale), comme un ``ALTER TABLE ADD COLUMN``.

    Parameters
    ----------
    folder : Path
        Dossier de fichiers ``AAAA-MM.parquet``.

    Returns
    -------
    pl.LazyFrame | None
        Table paresseuse, ou ``None`` si aucun fichier.
    """
    files = list_parquet(folder)
    if not files:
        return None
    return pl.concat([pl.scan_parquet(f) for f in files], how="diagonal_relaxed")


def read_processed(program: str, base: Path) -> pl.DataFrame:
    """Charge la table traitée d'un programme (tous les mois).

    Parameters
    ----------
    program : str
        Nom court du programme (ex. ``mve_notification``).
    base : Path
        Dossier du pipeline (``workspace.files_path / config.BASE_DIR``).

    Returns
    -------
    pl.DataFrame
        Table longue enrichie ; vide si aucun fichier.
    """
    lf = scan_monthly(ProgramPaths(base, program).processed())
    return lf.collect() if lf is not None else pl.DataFrame()


def swap_rebuild(paths: ProgramPaths) -> None:
    """Remplace les fichiers mensuels vivants par ceux du rechargement complet.

    Fichier par fichier (le montage du bucket ne renomme pas forcément les
    dossiers) : les mois vivants absents de la reconstruction sont supprimés,
    puis chaque mois reconstruit remplace le mois vivant (``Path.replace``).

    Parameters
    ----------
    paths : ProgramPaths
        Chemins du programme en mode reconstruction (``rebuild=True``).
    """
    live = ProgramPaths(paths.base, paths.program)
    pairs = [(paths.compiled(k), live.compiled(k)) for k in KINDS] + [(paths.processed(), live.processed())]
    for new_dir, live_dir in pairs:
        rebuilt = {p.name: p for p in list_parquet(new_dir)}
        for stale in list_parquet(live_dir):
            if stale.name not in rebuilt:
                stale.unlink()
        live_dir.mkdir(parents=True, exist_ok=True)
        for name, path in rebuilt.items():
            Path(path).replace(live_dir / name)
    remove_tree(paths.base / "data" / "_rebuild" / paths.program)


def _state_file(base: Path) -> Path:
    return base / "state" / "watermarks.json"


def read_watermark(base: Path, program: str) -> str | None:
    """Lit le filigrane (début du dernier run réussi) d'un programme.

    Parameters
    ----------
    base : Path
        Dossier du pipeline.
    program : str
        Nom court du programme.

    Returns
    -------
    str | None
        Horodatage ``AAAA-MM-JJTHH:MM:SS``, ou ``None`` (première exécution).
    """
    path = _state_file(base)
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8")).get(program)


def write_watermark(base: Path, program: str, value: str) -> None:
    """Enregistre le filigrane d'un programme (écriture atomique).

    Parameters
    ----------
    base : Path
        Dossier du pipeline.
    program : str
        Nom court du programme.
    value : str
        Horodatage ``AAAA-MM-JJTHH:MM:SS`` (début du run).
    """
    path = _state_file(base)
    state = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
    state[program] = value
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_text(json.dumps(state, indent=2, sort_keys=True), encoding="utf-8")
    Path(tmp).replace(path)


class RunLock:
    """Verrou fichier empêchant deux runs simultanés, avec battement.

    Le run actif rafraîchit l'heure du verrou après chaque lot. Un verrou dont
    l'heure n'a pas bougé depuis ``stale_minutes`` est considéré mort (pod tué
    sans pouvoir le retirer) et peut être repris.

    Parameters
    ----------
    base : Path
        Dossier du pipeline.
    run_id : str
        Identifiant du run qui prend le verrou.
    stale_minutes : int, optional
        Délai d'inactivité au-delà duquel un verrou est mort.
    """

    def __init__(self, base: Path, run_id: str, stale_minutes: int = config.LOCK_STALE_MINUTES) -> None:
        self.path = base / "state" / "run.lock"
        self.run_id = run_id
        self.stale = timedelta(minutes=stale_minutes)

    def holder(self) -> dict | None:
        """Contenu du verrou actif, s'il y en a un.

        Returns
        -------
        dict | None
            ``{"run_id", "heartbeat"}`` d'un verrou vivant, sinon ``None``.
        """
        if not self.path.exists():
            return None
        try:
            content = json.loads(self.path.read_text(encoding="utf-8"))
            heartbeat = datetime.fromisoformat(content["heartbeat"])
        except (ValueError, KeyError):
            return None
        return content if datetime.now(UTC) - heartbeat < self.stale else None

    def acquire(self) -> bool:
        """Prend le verrou s'il est libre ou mort.

        Returns
        -------
        bool
            Faux si un autre run tient un verrou vivant.
        """
        if self.holder() is not None:
            return False
        self.heartbeat()
        return True

    def heartbeat(self) -> None:
        """Écrit l'heure courante dans le verrou."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        content = {"run_id": self.run_id, "heartbeat": datetime.now(UTC).isoformat()}
        self.path.write_text(json.dumps(content), encoding="utf-8")

    def release(self) -> None:
        """Retire le verrou."""
        self.path.unlink(missing_ok=True)
