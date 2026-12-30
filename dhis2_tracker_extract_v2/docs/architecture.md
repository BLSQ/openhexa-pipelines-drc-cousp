# Architecture — `dhis2_tracker_extract_v2`

Référence technique pour faire évoluer le pipeline (développeurs et agents).
Le fonctionnement côté utilisateur est dans le [README](../README.md) ; les
raisons des choix sont dans [decisions.md](decisions.md).

## Contraintes à respecter

- **Fichiers uniquement** : aucune écriture en base, aucun dataset. Ne jamais
  toucher aux tables v1 (`mve_*_events`) ni à `dhis2_extract_state`.
- **Comportement de référence** : les scénarios de bout en bout de
  `tests/test_pipeline.py` (`test_scenario_*`) fixent le résultat attendu dans
  `processed/` (D19). L'extraction et l'enrichissement (`get_enrollments`,
  `get_tracked_entities`, `add_value_norm`, `enrich_events`, décodeur…) ne se
  modifient pas sans qu'ils passent.
- **Migration depuis la v1** (`../dhis2_tracker_extract/`) : même contenu
  d'événements que la table v1 (mêmes événements, mêmes lignes, mêmes
  valeurs), vérifié en production par `scripts/compare_with_v1.py`. Seul écart
  voulu (D16) : les colonnes d'enrôlement et de personne portent la dernière
  version connue, là où la v1 garde celle de la dernière extraction de
  l'événement.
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
| `pipeline.py` | Paramètres OpenHexa, orchestration des étapes, reconstruction de `processed/`, gestion d'erreur par programme | `dhis2_tracker_extract_v2`, `run_program_steps`, `rebuild_processed` |
| `toolbox.py` | Appels DHIS2, décodage, enrichissement (fonctions v1) + extraction par curseur | `iter_event_batches`, `fetch_references`, `fetch_updated_references`, `enrich_batch` |
| `storage.py` | Chemins, écriture atomique, fusion mensuelle, mois à reconstruire, échange `full_refresh`, filigrane, verrou | `ProgramPaths`, `merge_into_monthly`, `affected_months`, `swap_rebuild`, `RunLock` |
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
    U["fetch_updated_references<br/>updatedAfter = filigrane"]
    RT["_queue/&lt;p&gt;/&lt;type&gt;/<br/>lots b… et r001"]
    MC["merge_into_monthly<br/>(supprimés gardés)"]
    C["latest/&lt;p&gt;/&lt;type&gt;/AAAA-MM.parquet"]
    AM["affected_months<br/>(_queue/ + latest/events)"]
    RB["_rebuild_month<br/>enrich_batch par morceaux"]
    P["processed/AAAA-MM.parquet"]
    D --> B --> F --> RT
    D --> U --> RT
    RT --> MC --> C
    RT --> AM --> RB
    C --> RB --> P
    RB -. "puis clear_queue" .-> RT
```

`processed/` est **dérivé** de `latest/` : un mois de `processed/` est
toujours réécrit en entier depuis le même mois de `latest/events`, joint à
**tous** les enrôlements et TEI compilés (chargés une fois par programme).

En `full_refresh`, `ProgramPaths(rebuild=True)` redirige `latest/` et
`processed/` vers `data/_rebuild/<programme>/` ; `_queue/` reste au même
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
│           ├── [rebuild_processed_only] latest_months() + rebuild_processed() puis return
│           ├── prepare_program()               rebuild : vide _queue/ et _rebuild/ ; renvoie updated_after
│           ├── retrieve_program()              étape 4
│           ├── retrieve_updated_references()   étape 4b (si updated_after : incrémental)
│           ├── compile_program()               étape 5 (_queue/ conservé)
│           ├── affected_months() | latest_months() (rebuild) → rebuild_processed()   étape 6
│           │     (+ mois au schéma différent : _months_with_other_structure)
│           ├── swap_rebuild() si rebuild ; clear_queue()                         étape 7
│           └── write_watermark()               étape 8 (sauf fenêtre manuelle)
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
- **Garde-fou** : `prepare_program` renvoie aussi `None` si
  `latest/<p>/events` est vide (dossiers supprimés à la main, nouvelle
  arborescence) : tout l'historique est extrait malgré un filigrane existant
  (log `complet (latest/ vide : filigrane ignoré)`). Sans lui, un run
  incrémental reconstruirait des mois de `processed/` depuis un `latest/`
  presque vide.
- `RunConfig.rebuild_processed_only` : refusé par `resolve_run_config` avec
  `full_refresh` ou une fenêtre manuelle ; ne lit ni n'écrit le filigrane et ne
  touche pas à `_queue/`.
- **Reprise** : `_queue/` n'est vidé qu'après l'étape 6. Un run interrompu
  entre la compilation et la fin laisse la file ; le run suivant la refusionne
  (idempotent, le plus récent gagne) et reconstruit les mêmes mois.

## Reconstruction de `processed/` (`rebuild_processed`)

1. `_load_references` : `scan_monthly(latest/<kind>).collect()` puis `unique`
   par clé (garde-fou), pour `enrollments` et `tracked_entities` ;
2. pour chaque mois : `latest/events/<mois>.parquet` lu en entier, puis par
   tranches de `REBUILD_CHUNK_ROWS` lignes : `enrich_batch` (fonctions v1) →
   `active_rows` (ni `deleted` ni `enrollment_deleted`, nuls = faux) → retrait
   des drapeaux → `enforce_schema(PROCESSED_SCHEMA)` → `_staging/<mois>/NNNN.parquet` ;
3. `write_parts_atomic` : un morceau est renommé, plusieurs sont concaténés en
   flux (`sink_parquet`) dans un `.tmp` puis renommés ; mois sans ligne active →
   fichier supprimé.

Mois concernés (`affected_months`, après la compilation) : mois de `created_at`
des événements de `_queue/events`, plus les mois de `latest/events` qui
contiennent un `tracked_entity_id` de `_queue/tracked_entities` ou un
`enrollment_id` de `_queue/enrollments` (lecture de ces deux colonnes
seulement). En `full_refresh` et en reconstruction seule : `latest_months`
(tous).

**Structure homogène** (`_months_with_other_structure`, D18) : après les mois
demandés, le schéma parquet (`pl.read_parquet_schema` : noms et types) d'un mois
reconstruit sert de référence ; tout autre fichier de `processed/` au schéma
différent est reconstruit avec les mêmes références (un mois sans événement
dans `latest/` est alors supprimé). Tous les fichiers mensuels ont donc le même
schéma, d'un run à l'autre. `rebuild_processed` renvoie tous les mois réécrits.

Une colonne d'attribut ne disparaît jamais en incrémental : la fusion de
`latest/tracked_entities` concatène en diagonale les lignes gardées et les
nouvelles, et garde donc la colonne (nulle pour les TEI rechargés sans
l'attribut), même si toutes les lignes d'un mois sont remplacées. Seul un
`full_refresh`, qui reconstruit `latest/` à partir de rien, la retire de tous
les mois.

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

### Références modifiées (`toolbox.fetch_updated_references`)

`get_enrollments` et `get_tracked_entities` (fonctions v1) acceptent
`updated_after` : sans liste d'UID, pagination classique avec
`updatedAfter=<filigrane>` (enrôlements avec `includeDeleted=true`, TEI en
`ACCESSIBLE`). Pas de `updatedBefore` (absent de l'API enrôlements) : une
référence modifiée pendant le run est prise tout de suite et reprise au run
suivant, sans effet de bord. Écrit en `_queue/<p>/<kind>/<p>_<run_id>_r001.parquet`.

**Non encore vérifié sur l'instance** : volume renvoyé par
`trackedEntities?updatedAfter=` (DHIS2 met à jour `updatedAt` d'un TEI quand un
de ses événements change), pagination profonde si une mise à jour en masse
touche beaucoup de TEI.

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
| `queue(kind)` | `data/_queue/<p>/<kind>` | idem (toujours vivant) |
| `latest(kind)` | `data/latest/<p>/<kind>` | `data/_rebuild/<p>/latest/<kind>` |
| `processed()` | `data/processed/<p>` | `data/_rebuild/<p>/processed` |
| `staging()` | `processed()/_staging` | idem sous `_rebuild` |
| `rebuild_root` | – | `data/_rebuild/<p>` (vidé au début d'un `full_refresh`, retiré après l'échange) |

Nom de lot : `batch_file_name(program, run_id, n, prefix="b")` →
`<programme>_<AAAAMMJJTHHMMSS>_b<NNN>.parquet` (`r<NNN>` pour les références
modifiées) ; l'ordre alphabétique est l'ordre chronologique (utilisé pour « le
plus récent gagne ») : dans un run, `r001` est fusionné après les lots `b…`.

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

Utilisée pour `latest/` (sans `drop_deleted`). Le mode `drop_deleted` n'est
plus utilisé par le pipeline (processed/ est reconstruit, voir plus haut) ; il
reste couvert par `tests/test_storage.py`.

Clés : `event_id` (events), `enrollment_id`, `tracked_entity_id`.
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
  extrait, après l'étape 4b et après chaque mois reconstruit (étape 6).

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

Appliqué avant chaque écriture : lots bruts (`RAW_*_SCHEMA`), morceaux de
`processed/` (`PROCESSED_SCHEMA`) et fichiers mensuels de `latest/` (drapeaux
en `optional`).

## Tests

```bash
# depuis la racine du dépôt, suite lancée isolément
python -m pytest dhis2_tracker_extract_v2/tests
ruff check --config pyproject.toml dhis2_tracker_extract_v2
```

| Fichier | Couvre |
|---|---|
| `conftest.py` | `FakeApi` (faux tracker API : tri, bornes inclusives/exclusives, pagination, filtres, `updatedAfter` des références), `make_event` |
| `test_batches.py` | taille des lots, égalités d'horodatage, filtres, départ du curseur, `updatedAt` manquant |
| `test_storage.py` | routage par mois, le plus récent gagne, règle des supprimés, évolution de schéma, échange, filigrane, verrou, mois à reconstruire, ordre des lots `b`/`r`, morceaux |
| `test_contracts.py` | `PROCESSED_SCHEMA` = types v1, colonnes dynamiques, erreurs |
| `test_pipeline.py` | `prepare_program` selon le mode (dont garde-fou `latest/` vide), validation des dates, reconstruction seule (par morceaux ou non) et incompatibilités, file conservée après compilation, structure homogène après un nouvel attribut ; **scénarios de bout en bout** sur faux DHIS2 avec résultat attendu explicite : premier run (décodage, enrichissement, supprimés, archive brute), incrémental (modification, suppression, ajout), rechargement complet (purge), références modifiées sans événement |
| `test_toolbox.py` | fonctions v1 (décodage, enrichissement, noms de programmes), `updatedAfter` des références |

Aucun test ne dépend du code v1 (D19). Ne pas lancer avec la suite v1 dans la
même session pytest : les deux pipelines importent `config` / `toolbox` en nom
nu et se masquent mutuellement.

Avertissements connus : `Casting from String to DateTime is deprecated` (Polars
1.x) — voir [decisions.md](decisions.md#conversion-des-dates-texte).

## Comparaison avec la v1 en production

`scripts/compare_with_v1.py` (notebook OpenHexa, lecture seule), mois par mois :

1. borne = `min(filigrane v1, filigrane v2) - MARGIN_HOURS` ; un événement dont
   une ligne a `updated_at ≥ borne` d'un côté est exclu des deux ;
2. `event_id` d'un seul côté (une suppression récente explique un cas isolé) ;
3. lignes `(event_id, data_element_id)` d'un seul côté ;
4. valeurs différentes par colonne commune (types alignés sur la v2, comparaison
   en texte), séparées en **événement** (vrai écart de parité) et
   **références** (enrôlement, TEI : v1 périmée, attendu) ; colonnes d'un seul
   côté ; total par colonne, tous mois confondus.

## Réglages (`config.py`)

| Constante | Défaut | Rôle |
|---|---|---|
| `PROGRAMS` | 3 programmes MVE | `{uid: nom court}` ; fige les noms de dossiers |
| `ORG_UNIT_PARENT` | `ymGeqzoPhN3` | Org unit racine (à reporter dans le décorateur) |
| `MAX_ROWS_PER_BATCH` | 1 000 000 | Taille d'un lot extrait en points de données |
| `REBUILD_CHUNK_ROWS` | 3 000 000 | Lignes enrichies par morceau à la reconstruction d'un mois |
| `PAGE_SIZE` | 1 000 | Événements par requête |
| `UID_BATCH_SIZE` / `TEI_PAGE_SIZE` | 200 / 250 | Requêtes enrôlements / TEI |
| `LOG_EVERY_PAGES` | 10 | Fréquence des logs de progression |
| `LOCK_STALE_MINUTES` | 60 | Verrou considéré mort |
| `BASE_DIR` | `pipelines/dhis2_tracker_extract_v2` | Racine dans les fichiers du workspace |
