from __future__ import annotations

PROGRAMS: dict[str, str] = {
    "wDFB7FFlYQM": "mve_notification",  # Notification d'alerte et investigation de cas
    "wyLS271t8Id": "mve_contacts",  # Fiche d'identification et suivi individuel des contacts
    "ebHbRt6ZxSq": "mve_vaccination",  # Registre de vaccination
}

ORG_UNIT_PARENT = "ymGeqzoPhN3"

PAGE_SIZE = 1000

TEI_PAGE_SIZE = 250

UID_BATCH_SIZE = 200

EVENT_FIELDS = (
    "event,status,program,trackedEntity,programStage,enrollment,orgUnit,"
    "occurredAt,createdAt,updatedAt,deleted,dataValues[dataElement,value]"
)

ENROLLMENT_FIELDS = "enrollment,enrolledAt,orgUnit,deleted,createdAt"

LOG_EVERY_PAGES = 10

MIN_DHIS2_MINOR = 38

MULTI_TEXT_TYPE = "MULTI_TEXT"

UPSERT_KEY = "event_id"

DELETED_FLAGS = ("deleted", "enrollment_deleted")

# Dossier du pipeline dans les fichiers du workspace (relatif à workspace.files_path).
BASE_DIR = "pipelines/dhis2_tracker_extract_v2"

# Taille maximale d'un lot extrait, en points de données (lignes événement x data element).
# Borne la mémoire de l'extraction et le travail perdu en cas d'arrêt : à ajuster d'après les
# logs [RAM …] (~2 Go par million de lignes à l'enrichissement, pod de 30 Go).
MAX_ROWS_PER_BATCH = 1_000_000

# Reconstruction d'un mois de processed/ : lignes enrichies par morceau. Un mois plus grand est
# traité en plusieurs morceaux, réunis en flux dans le fichier mensuel.
REBUILD_CHUNK_ROWS = 3_000_000

# Un verrou dont le battement n'a pas bougé depuis ce délai est considéré mort.
LOCK_STALE_MINUTES = 60
