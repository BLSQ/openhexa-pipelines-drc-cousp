# Architecture — `dhis2_tracker_extract_v2`

Référence technique pour faire évoluer le pipeline (développeurs et agents).
Le fonctionnement côté utilisateur est dans le [README](../README.md) ; les
raisons des choix sont dans [decisions.md](decisions.md).

## Contraintes à respecter

- **Fichiers uniquement** : aucune écriture en base, aucun dataset. Ne jamais
  toucher aux tables v1 (`mve_*_events`) ni à `dhis2_extract_state`.
- **Parité avec la v1** (`../dhis2_tracker_extract/`) : `processed/` doit
  reproduire la table v1 ligne à ligne. Les fonctions v1 de `toolbox.py`
  (`get_enrollments`, `get_tracked_entities`, `add_value_norm`, `enrich_events`,
  décodeur…) ne se modifient pas sans adapter `tests/test_parity.py` et en
  connaître l'effet sur la parité.
- **Déploiement** : pousser comme pipeline OpenHexa distinct ; jamais sur
  `dhis2-extract-events` (v1 en production).
- `openhexa pipelines push` lit les décorateurs `@parameter` par analyse
  statique : chaque `default=` doit être un **littéral** (`"ymGeqzoPhN3"`, pas
  `config.ORG_UNIT_PARENT`). L'org unit racine est donc à changer à deux
  endroits (`config.py` et le décorateur).
- `workspace.yaml` contient des identifiants locaux : ne pas l'afficher, ne pas
  le committer (ignoré par `.gitignore`, non envoyé par le push).

## Modules

| Fichier | Responsabilité | Points d'entrée |
|---|---|---|
| `pipeline.py` | Paramètres OpenHexa, orchestration des 7 étapes, gestion d'erreur par programme | `dhis2_tracker_extract_v2`, `run_program_steps` |
| `toolbox.py` | Appels DHIS2, décodage, enrichissement (fonctions v1) + extraction par curseur | `iter_event_batches`, `fetch_references`, `enrich_batch` |
| `storage.py` | Chemins, écriture atomique, fusion mensuelle, échange `full_refresh`, filigrane, verrou | `ProgramPaths`, `merge_into_monthly`, `swap_rebuild`, `RunLock` |
| `contracts.py` | Types des colonnes de base ; conversion des colonnes dynamiques | `enforce_schema`, `PROCESSED_SCHEMA`, `RAW_*_SCHEMA` |
| `config.py` | Constantes (programmes, tailles, champs, dossiers) | – |
| `scripts/compare_with_v1.py` | Comparaison v1 (base) / v2 (fichiers), lecture seule, hors pipeline | `compare_program` |

Les imports sont en **nom nu** (`import config`) : OpenHexa exécute
`pipeline.py` avec son dossier dans `sys.path`. Pas de `__init__.py` à la racine.

## Flux de données

```mermaid
%%{init: {"theme": "neutral", "themeVariables": {"fontFamily": "Barlow", "fontSize": "12px"}}}%%
flowchart TD
    D[("DHIS2<br/>tracker API")]
    B["iter_event_batches<br/>(curseur updatedAt)"]
    F["fetch_references<br/>enrôlements + TEI du lot"]
    RT["raw/&lt;type&gt;/retrieved/<br/>3 fichiers par lot"]
    EN["enrich_batch<br/>add_value_norm + enrich_events"]
    ST["processed/_staging/"]
    MP["merge_into_monthly<br/>drop_deleted=True"]
    P["processed/AAAA-MM.parquet"]
    MC["merge_into_monthly<br/>drop_deleted=False"]
    C["raw/&lt;type&gt;/compiled/AAAA-MM.parquet"]
    D --> B --> F --> RT
    RT --> EN --> ST --> MP --> P
    RT --> MC --> C
    MC -. "puis suppression" .-> RT
```

En `full_refresh`, `ProgramPaths(rebuild=True)` redirige `compiled/` et
`processed/` vers `data/_rebuild/<programme>/` ; `retrieved/` reste au même
endroit. `swap_rebuild` déplace ensuite les fichiers vers les dossiers vivants.

## Orchestration (`pipeline.py`)

```
dhis2_tracker_extract_v2()
├── resolve_run_config()        → RunConfig (frozen) : mode, run_id, watermark_value
├── RunLock.acquire()           → sinon warning + return (succès)
├── connect_dhis2()
├── load_metadata()             → Metadata + metadata/*.parquet
├── for program: process_program()
│     └── run_program_steps()   chaque étape dans `with _step("nom")`
│           ├── prepare_program()     rebuild : vide retrieved/ et _rebuild/ ; renvoie updated_after
│           ├── retrieve_program()    étape 4
│           ├── enrich_program()      étape 5
│           ├── compile_program()     étape 6 (+ swap_rebuild si rebuild)
│           └── write_watermark()     étape 7 (sauf fenêtre manuelle)
├── RunLock.release()           (finally)
└── RuntimeError si au moins un programme a échoué
```

- `_step(name)` transforme toute exception du bloc en `StepError(name)` (cause
  d'origine dans `__cause__`). `process_program` n'attrape que `StepError` : un
  bug hors étape remonte et arrête le run.
- `RunConfig.rebuild = full_refresh and not manual_window` ;
  `prepare_program` renvoie `None` (pas de curseur de départ) en fenêtre
  manuelle, en `full_refresh` ou sans filigrane.
- `watermark_value` (`%Y-%m-%dT%H:%M:%S`, UTC) sert à la fois de borne
  `updatedBefore` et de futur filigrane.

## Extraction par curseur (`toolbox.iter_event_batches`)

Paramètres fixes : `program`, org unit + `DESCENDANTS`, `includeDeleted=true`,
`fields=config.EVENT_FIELDS`, `updatedBefore`, `order=updatedAt:asc`, et
`occurredAfter/Before` en fenêtre manuelle. Boucle :

1. `page=1&pageSize=PAGE_SIZE&updatedAfter=<curseur>` ;
2. page ajoutée au lot (colonne technique `_read` = numéro de lecture) ;
3. page incomplète → fin ;
4. page pleine → **balayage d'égalité** : tous les événements dans
   `(last - 1 ms, last + 1 ms)` sont relus (pagination classique sur cette
   fenêtre étroite) ;
5. `cursor = last + 1 ms` si `last == cursor` (page entière sur un même instant,
   bornes inclusives), sinon `cursor = last` ;
6. lot ≥ `max_rows` → `flush()` : dédoublonnage (dernière `_read` par
   `event_id`), dates converties, `yield`.

Correct que DHIS2 traite `updatedAfter` comme inclusif ou exclusif (testé dans
les deux cas, `tests/test_batches.py`). Les doublons entre lots sont résolus par
la fusion (le fichier le plus récent gagne).

**Non encore vérifié sur l'instance** : tri `order=updatedAt:asc`, millisecondes
acceptées dans `updatedAfter`, sémantique des bornes. Vérification :
`/api/tracker/events?program=…&fields=event,updatedAt&order=updatedAt:asc&updatedAfter=<updatedAt exact d'un événement>`.

### Versions DHIS2

`toolbox.check_dhis2_version` exige ≥ 2.38 ; les paramètres du tracker API
s'adaptent à la version :

| | < 2.41 | ≥ 2.41 |
|---|---|---|
| Périmètre org unit | `ouMode` | `orgUnitMode` |
| Filtre TEI / enrôlements par UID | `trackedEntity` / `enrollment` | `trackedEntities` / `enrollments` |
| Séparateur des listes d'UID | `;` | `,` |
| Clé de la liste dans la réponse | `instances` | `events` / `enrollments` / `trackedEntities` |

## Stockage (`storage.py`)

### Chemins (`ProgramPaths`)

| Méthode | Vivant | `rebuild=True` |
|---|---|---|
| `retrieved(kind)` | `data/raw/<p>/<kind>/retrieved` | idem (toujours vivant) |
| `compiled(kind)` | `data/raw/<p>/<kind>/compiled` | `data/_rebuild/<p>/raw/<p>/<kind>/compiled` |
| `processed()` | `data/processed/<p>` | `data/_rebuild/<p>/processed/<p>` |
| `staging()` | `processed()/_staging` | idem sous `_rebuild` |

Nom de lot : `batch_file_name(program, run_id, n)` →
`<programme>_<AAAAMMJJTHHMMSS>_b<NNN>.parquet` ; l'ordre alphabétique est l'ordre
chronologique (utilisé pour « le plus récent gagne »).

### Fusion mensuelle (`merge_into_monthly`)

```
fichiers d'entrée (ordre = ancienneté)
   │  1. chaque fichier réparti par mois de created_at
   ▼     → target/_spool/<mois>/<index fichier>.parquet
pour chaque mois (un seul en mémoire) :
   2. garder, par clé, les lignes du fichier d'index le plus élevé
   3. retirer du fichier mensuel existant toutes les lignes de ces clés
   4. drop_deleted : retirer les lignes où deleted OU enrollment_deleted (nuls = faux),
                     puis supprimer ces colonnes
   5. enforce_schema → écriture atomique (ou suppression si le mois est vide)
```

Clés : `event_id` (events, processed), `enrollment_id`, `tracked_entity_id`.
`MONTH_COL = "created_at"` ; mois nul → `unknown`.

### Écriture atomique et échange

- `write_parquet_atomic` : écrit `*.tmp` puis `Path.replace` (pas de fichier à
  moitié écrit lisible).
- `swap_rebuild` : **fichier par fichier** (le montage du bucket ne renomme pas
  forcément les dossiers) ; les mois vivants absents de la reconstruction sont
  supprimés ; `_rebuild/<p>` est ensuite retiré.

### État

- `state/watermarks.json` : `{nom_court: "AAAA-MM-JJTHH:MM:SS"}` (UTC), écriture
  atomique, une clé par programme.
- `state/run.lock` : `{"run_id", "heartbeat"}`. `holder()` ne renvoie le verrou
  que si `heartbeat` a moins de `LOCK_STALE_MINUTES`. Battement après chaque lot
  extrait (étape 4 seulement).

## Contrats (`contracts.py`)

`enforce_schema(df, schema, required, optional, dynamic_dtype=String)` :

1. colonne `required` absente → `ValueError` ;
2. colonne de base absente → ajoutée, nulle et typée ;
3. chaque colonne convertie strictement : type du schéma (base ou `optional`),
   sinon `String` (colonnes dynamiques : attributs TEI, `level_N_name`) ;
4. conversion impossible → `ValueError("Conversion au schéma contractuel impossible…")`.

`PROCESSED_SCHEMA` reprend les types réels des tables v1 :

| Type v1 (Postgres) | Polars |
|---|---|
| `text` | `String` |
| `timestamp without time zone` (`occurred_at`, `created_at`, `updated_at`, `enrolled_at`) | `Datetime("us")` |
| `date` (`created_at_tei`, `updated_at_tei`) | `Date` |

Appliqué avant chaque écriture : lots bruts (`RAW_*_SCHEMA`), staging et fichiers
mensuels (`PROCESSED_SCHEMA`, drapeaux en `optional` pour `compiled/`).

## Tests

```bash
# depuis la racine du dépôt, suite lancée isolément
python -m pytest dhis2_tracker_extract_v2/tests
ruff check --config pyproject.toml dhis2_tracker_extract_v2
```

| Fichier | Couvre |
|---|---|
| `conftest.py` | `FakeApi` (faux tracker API : tri, bornes inclusives/exclusives, pagination, filtres), `make_event` |
| `test_batches.py` | taille des lots, égalités d'horodatage, filtres, départ du curseur, `updatedAt` manquant |
| `test_storage.py` | routage par mois, le plus récent gagne, règle des supprimés, évolution de schéma, échange, filigrane, verrou |
| `test_contracts.py` | `PROCESSED_SCHEMA` = types v1, colonnes dynamiques, erreurs |
| `test_pipeline.py` | `prepare_program` selon le mode, validation des dates |
| `test_toolbox.py` | fonctions v1 (décodage, enrichissement, noms de programmes) |
| `test_parity.py` | charge le **vrai** `../dhis2_tracker_extract/toolbox.py` ; 3 runs (complet, incrémental avec modification/suppression/ajout, `full_refresh`) ; v2 == v1 |

Ne pas lancer avec la suite v1 dans la même session pytest : les deux pipelines
importent `config` / `toolbox` en nom nu et se masquent mutuellement.

Avertissements connus : `Casting from String to DateTime is deprecated` (Polars
1.x) — voir [decisions.md](decisions.md#conversion-des-dates-texte).

## Comparaison avec la v1 en production

`scripts/compare_with_v1.py` (notebook OpenHexa, lecture seule), mois par mois :

1. borne = `min(filigrane v1, filigrane v2) - MARGIN_HOURS` ; un événement dont
   une ligne a `updated_at ≥ borne` d'un côté est exclu des deux ;
2. `event_id` d'un seul côté (une suppression récente explique un cas isolé) ;
3. lignes `(event_id, data_element_id)` d'un seul côté ;
4. valeurs différentes par colonne commune (types alignés sur la v2, comparaison
   en texte) ; colonnes d'un seul côté.

## Réglages (`config.py`)

| Constante | Défaut | Rôle |
|---|---|---|
| `PROGRAMS` | 3 programmes MVE | `{uid: nom court}` ; fige les noms de dossiers |
| `ORG_UNIT_PARENT` | `ymGeqzoPhN3` | Org unit racine (à reporter dans le décorateur) |
| `MAX_ROWS_PER_BATCH` | 500 000 | Taille d'un lot en points de données |
| `PAGE_SIZE` | 1 000 | Événements par requête |
| `UID_BATCH_SIZE` / `TEI_PAGE_SIZE` | 200 / 250 | Requêtes enrôlements / TEI |
| `LOG_EVERY_PAGES` | 10 | Fréquence des logs de progression |
| `LOCK_STALE_MINUTES` | 60 | Verrou considéré mort |
| `BASE_DIR` | `pipelines/dhis2_tracker_extract_v2` | Racine dans les fichiers du workspace |
