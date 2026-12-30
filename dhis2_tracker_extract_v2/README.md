# Pipeline d'extraction des trackers MVE (DHIS2)

Ce pipeline OpenHexa extrait les événements des **programmes tracker MVE**
(17ᵉ épidémie de Maladie à Virus Ebola, COUSP-RDC) depuis une instance DHIS2,
les enrichit (libellés, personne, inscription, géographie) et les écrit en
**fichiers parquet** dans les fichiers du workspace. Aucune écriture en base,
aucun dataset.

| Nom court | UID | Programme |
|---|---|---|
| `mve_notification` | `wDFB7FFlYQM` | Notification d'alerte et investigation de cas |
| `mve_contacts` | `wyLS271t8Id` | Fiche d'identification et suivi individuel des contacts |
| `mve_vaccination` | `ebHbRt6ZxSq` | Registre de vaccination |

Ces trois programmes sont la valeur par défaut ; tout programme tracker
(`WITH_REGISTRATION`) peut être passé dans `program_uids`.

Architecture et choix de conception : voir [`docs/`](docs/).

---

## Les données DHIS2 extraites

```mermaid
%%{init: {"theme": "neutral", "themeVariables": {"fontFamily": "Barlow", "fontSize": "12px"}}}%%
flowchart LR
    TEI["<b>Tracked entity</b> (la personne)<br/>num_epid, sexe, âge…"]
    ENR["<b>Enrôlement</b><br/>date et org unit d'inscription"]
    EVT["<b>Événement</b> (un formulaire)<br/>stage, dates, org unit"]
    DV["<b>Data values</b><br/>une valeur par data element"]
    TEI -- "1 → n" --> ENR -- "1 → n" --> EVT -- "1 → n" --> DV
```

Le pipeline part des **événements**, puis va chercher les enrôlements et
personnes **référencés par ces événements**, ainsi que ceux **modifiés depuis le
dernier run** (une personne corrigée sans modification d'événement). Le résultat
est au **format long** : une ligne par couple (événement × data element),
complétée des colonnes de la personne, de l'inscription et de la géographie,
toujours dans leur **dernière version connue**.

---

## Les étapes

```mermaid
%%{init: {"theme": "neutral", "themeVariables": {"fontFamily": "Barlow", "fontSize": "12px"}}}%%
flowchart TD
    P1["1 · Paramètres"]
    P2["2 · Connexion DHIS2"]
    P3["3 · Métadonnées<br/>→ metadata/"]
    L{"Un autre run<br/>en cours ?"}
    W["Avertissement<br/>fin en succès"]
    LOOP{{"Pour chaque programme"}}
    P4["4 · Extraction par lots<br/>→ _queue/"]
    P4B["4b · Références modifiées<br/>→ _queue/"]
    P5["5 · Compilation<br/>_queue/ → latest/"]
    P6["6 · Reconstruction des mois concernés<br/>latest/ → processed/"]
    P7["7 · Finalisation<br/>vide _queue/"]
    P8["8 · Filigrane"]
    FIN["Fin<br/>en échec si un programme a échoué"]

    P1 --> P2 --> P3 --> L
    L -- oui --> W
    L -- non --> LOOP --> P4 --> P4B --> P5 --> P6 --> P7 --> P8 --> LOOP
    LOOP -- terminé --> FIN
```

| # | Étape | Ce qu'elle fait |
|---|---|---|
| 1 | Paramètres | Valide les dates, choisit le mode (voir [Modes](#modes-dexécution)), note l'heure de début du run |
| 2 | Connexion | Ouvre la connexion DHIS2 et lit la version de l'instance |
| 3 | Métadonnées | Data elements, option sets, org units → `metadata/*.parquet` (écrasés à chaque run) |
| 4 | Extraction | Récupère les événements modifiés **par lots** ; 3 fichiers par lot dans `_queue/` |
| 4b | Références modifiées | En incrémental : enrôlements et personnes modifiés depuis le filigrane → `_queue/` |
| 5 | Compilation | Met à jour les fichiers mensuels bruts de `latest/` |
| 6 | Reconstruction | Réécrit les mois de `processed/` concernés, depuis `latest/` |
| 7 | Finalisation | Échange le rechargement complet éventuel, puis vide `_queue/` |
| 8 | Filigrane | Enregistre l'heure de début du run comme point de départ du prochain |

Un programme en échec n'arrête pas les autres ; le run est marqué en échec à la
fin, avec le nom du programme et de l'étape, par exemple
`mve_contacts : échec pendant l'étape « extraction » — HTTPError: …`.

---

## Étape 4 — Extraction par lots

Les événements sont triés par **date de modification** (`updatedAt`) et lus
page par page en avançant un **curseur** : chaque requête demande « les
suivants après le dernier vu ».

```mermaid
%%{init: {"theme": "neutral", "themeVariables": {"fontFamily": "Barlow", "fontSize": "12px"}}}%%
flowchart TD
    S["curseur = filigrane<br/>(ou rien : tout l'historique)"]
    R["Demande à DHIS2 les événements<br/>modifiés après le curseur<br/>et avant le début du run"]
    A["ajoute la page au lot en cours<br/>curseur = dernier updatedAt"]
    F{"dernière page ?"}
    M{"lot plein ?<br/>(MAX_ROWS_PER_BATCH)"}
    Y["écrit le lot<br/>+ ses enrôlements et personnes"]
    E["écrit le dernier lot · fin"]

    S --> R --> A --> F
    F -- oui --> E
    F -- non --> M
    M -- oui --> Y --> R
    M -- non --> R
```

- Un lot fait environ `MAX_ROWS_PER_BATCH` **points de données** (lignes
  événement × data element, 1 000 000 par défaut), quelle que soit la période
  couverte : la mémoire reste bornée même pour un historique de plusieurs années.
- Pour chaque lot, les **enrôlements** et **personnes** référencés sont
  récupérés ; les trois fichiers portent le même nom
  (`<programme>_<début du run>_b001.parquet`).
- Les événements et enrôlements **supprimés** dans DHIS2 sont aussi récupérés,
  pour pouvoir les retirer à l'étape 6.
- Un événement modifié **pendant** le run est récupéré au run suivant.

### Étape 4b — Références modifiées

En mode incrémental seulement, le pipeline demande aussi à DHIS2 les
**enrôlements** et **personnes** modifiés depuis le filigrane, même si aucun de
leurs événements n'a changé : un âge corrigé, un enrôlement clôturé ou supprimé.
Ils rejoignent `_queue/` (`<programme>_<début du run>_r001.parquet`).

---

## Étape 5 — Compilation des données brutes

Pour les trois types bruts (événements, enrôlements, personnes), chaque
enregistrement de `_queue/` remplace sa version précédente dans `latest/`,
**supprimés compris** (drapeau `deleted`) : `latest/` est l'archive de la
dernière version brute de chaque enregistrement.

Les fichiers sont **mensuels par mois de création** (`created_at`) : la date de
création ne change jamais, un enregistrement reste donc toujours dans le même
fichier. Sans date de création → `unknown.parquet`.

`_queue/` n'est **pas** vidé ici : il désigne les mois à reconstruire à
l'étape 6.

---

## Étape 6 — Reconstruction de `processed/`

```mermaid
%%{init: {"theme": "neutral", "themeVariables": {"fontFamily": "Barlow", "fontSize": "12px"}}}%%
flowchart LR
    Q["mois concernés<br/>(file _queue/)"]
    R["latest/events/&lt;mois&gt;<br/>+ tous les enrôlements et personnes"]
    D["décode les codes<br/>→ value_norm"]
    J["ajoute inscription, personne,<br/>libellés, niveaux géo"]
    O["processed/&lt;mois&gt;.parquet<br/>réécrit en entier"]
    Q --> R --> D --> J --> O
```

`processed/` est une table **dérivée** de `latest/` : un mois de `processed/`
est réécrit en entier à partir du même mois de `latest/events`, joint à la
**dernière version** des enrôlements et personnes. Mois concernés :

- les mois de création des événements extraits ;
- les mois contenant un événement dont l'enrôlement ou la personne est dans la
  file (modifié, ou ramené avec un événement modifié).

Les événements supprimés, ou dont l'enrôlement est supprimé, n'ont pas de ligne.

**Structure identique pour tous les mois** : après ces mois, la structure
(colonnes et types) des autres fichiers de `processed/` est comparée à celle des
mois reconstruits. Si elle diffère (nouvel attribut de la personne, nouveau
niveau géographique), ces mois sont reconstruits aussi (log
`structure modifiée : N autre(s) mois reconstruit(s)…`). Tous les fichiers
mensuels se réunissent donc toujours en une seule table sans écart de colonnes.
Un mois très volumineux est traité par morceaux de `REBUILD_CHUNK_ROWS` lignes
(3 000 000 par défaut), réunis ensuite dans le fichier mensuel.

```
latest/events/2026-11      personnes (dernière version)     processed/2026-11 (réécrit)
event  personne  supp.       personne  âge                    event  personne  âge
e1     t1        non         t1        35  ← corrigé          e1     t1        35
e2     t1        OUI         t2        5                      e3     t2        5
e3     t2        non
```

`e1` prend l'âge corrigé de `t1` même sans modification d'événement · `e2`
supprimé → pas de ligne.

---

## Étapes 7 et 8 — Finalisation, filigrane et modes d'exécution

Une fois `processed/` à jour, `_queue/` est vidé (et, en rechargement
complet, les fichiers reconstruits remplacent les fichiers en place).

Le filigrane d'un programme = **heure de début** du dernier run réussi
(`state/watermarks.json`). Le run suivant reprend à partir de là :

```
run A  06:00 ──────── fin  → filigrane = 06:00
run B  09:00 ──── fin      → récupère ce qui a été modifié entre 06:00 et 09:00
```

### Modes d'exécution

```mermaid
%%{init: {"theme": "neutral", "themeVariables": {"fontFamily": "Barlow", "fontSize": "12px"}}}%%
flowchart TD
    Q0{"rebuild_processed_only ?"}
    Q1{"occurred_after ou<br/>occurred_before rempli ?"}
    Q2{"full_refresh ?"}
    Q3{"filigrane existant<br/>et latest/ non vide ?"}
    M0["<b>Reconstruction seule</b><br/>processed/ réécrit depuis latest/<br/>aucune extraction, filigrane ni lu ni écrit"]
    M1["<b>Fenêtre manuelle</b><br/>filtre sur la date de survenue<br/>filigrane ni lu ni écrit"]
    M2["<b>Rechargement complet</b><br/>tout l'historique,<br/>reconstruit à côté puis échangé"]
    M3["<b>Incrémental</b><br/>depuis le filigrane"]
    M4["<b>Première exécution</b><br/>tout l'historique"]
    Q0 -- oui --> M0
    Q0 -- non --> Q1
    Q1 -- oui --> M1
    Q1 -- non --> Q2
    Q2 -- oui --> M2
    Q2 -- non --> Q3
    Q3 -- oui --> M3
    Q3 -- non --> M4
```

| Mode | Ce qui est extrait | Filigrane |
|---|---|---|
| Première exécution (ou `latest/` vide) | tout l'historique | écrit |
| Incrémental | modifié depuis le filigrane | écrit |
| Fenêtre manuelle | événements survenus dans la fenêtre | ni lu ni écrit |
| Rechargement complet (`full_refresh`) | tout l'historique | écrit |
| Reconstruction seule (`rebuild_processed_only`) | rien : `processed/` est réécrit depuis `latest/` | ni lu ni écrit |

**Reconstruction seule** : utile après un changement de libellés d'options ou
de hiérarchie géographique dans DHIS2. Les métadonnées sont rechargées, puis
tous les mois de `processed/` sont réécrits, sans extraire d'événements. Ne se
combine ni avec `full_refresh` ni avec une fenêtre manuelle.

**Rechargement complet** : tout est reconstruit dans `data/_rebuild/` sans
toucher aux fichiers en place ; ils ne sont remplacés qu'une fois la
reconstruction réussie. Les événements purgés de DHIS2 et les colonnes obsolètes
disparaissent alors. Un rechargement interrompu laisse les fichiers en place
intacts. Avec une fenêtre manuelle, `full_refresh` est ignoré.

---

## Fichiers produits

Sous `pipelines/dhis2_tracker_extract_v2/` dans les fichiers du workspace (créés
automatiquement) :

```
pipelines/dhis2_tracker_extract_v2/
├── metadata/                     programmes, data elements, option sets, org units
├── state/
│   ├── watermarks.json           {"mve_notification": "2026-12-24T06:00:12", …}
│   └── run.lock                  présent seulement pendant un run
└── data/
    ├── processed/                ← données finales (table d'analyse)
    │   └── <programme>/          2026-11.parquet, 2026-12.parquet…
    ├── latest/                   dernière version brute de chaque enregistrement
    │   └── <programme>/
    │       ├── events/           2026-11.parquet, 2026-12.parquet…
    │       ├── enrollments/      idem
    │       └── tracked_entities/ idem
    ├── _queue/                   lots du run en cours (vide après un run réussi)
    │   └── <programme>/{events,enrollments,tracked_entities}/
    └── _rebuild/                 seulement pendant un full_refresh
        └── <programme>/{processed,latest/…}/
```

| Dossier | Contenu | Supprimés DHIS2 |
|---|---|---|
| `processed/` | table longue enrichie, prête pour l'analyse | retirés |
| `latest/` | dernière version brute de chaque enregistrement | gardés (drapeau) |
| `_queue/`, `_rebuild/` | fonctionnement interne du pipeline, à ignorer | – |

Si les dossiers sont supprimés à la main, le run suivant extrait tout
l'historique, même si `state/watermarks.json` existe encore (`latest/` vide :
filigrane ignoré).

### Lire la table traitée (notebook)

```python
import polars as pl
from pathlib import Path
from openhexa.sdk import workspace

folder = Path(workspace.files_path) / "pipelines/dhis2_tracker_extract_v2/data/processed/mve_notification"
df = pl.concat(
    [pl.scan_parquet(f) for f in sorted(folder.glob("*.parquet"))],
    how="diagonal_relaxed",   # les mois anciens n'ont pas forcément les colonnes récentes
).collect()
```

### Colonnes de la table traitée

Une ligne par couple (événement × data element) :

| Colonne | Origine | Description |
|---|---|---|
| `event_id` | événement | Identifiant de l'événement |
| `status` | événement | Statut de l'événement |
| `program_id`, `program_stage_id`, `program_stage_name` | événement / métadonnées | Programme et stage |
| `tracked_entity_id`, `enrollment_id` | événement | Personne et enrôlement |
| `organisation_unit_id`, `level_{n}_name` | événement / hiérarchie géo | Org unit et libellés de niveau (province, ZS, AS…) |
| `occurred_at`, `created_at`, `updated_at` | événement | Horodatages |
| `enrolled_at`, `enrollment_org_unit` | enrôlement | Date et org unit d'inscription |
| `created_at_tei`, `updated_at_tei` | personne | Dates de la personne |
| `data_element_id`, `data_element_name`, `value_type`, `option_set_id` | événement / métadonnées | Data element |
| `value` | événement | Valeur brute (code stocké) |
| `value_norm` | calculé | Valeur décodée (libellé d'option ; texte/date/numérique conservés tels quels) |
| *attributs de la personne* | personne | num_epid, sexe, âge, date de notification… (une colonne par attribut) |

Les attributs de la personne sont nommés d'après leur libellé DHIS2. Tous les
mois portent **les mêmes** colonnes d'attributs (vides si sans objet) : un
nouvel attribut fait reconstruire tous les mois à l'étape 6. La lecture
diagonale ci-dessus reste une précaution sans effet.

Un attribut **retiré** dans DHIS2 (ou dont toutes les valeurs ont été effacées)
garde sa colonne : les personnes rechargées depuis ont une valeur vide, les
autres gardent leur ancienne valeur. Les runs incrémentaux ne suppriment jamais
de colonne, pour ne pas casser les analyses qui la lisent. Seul un
`full_refresh` la retire, et reconstruit alors tous les mois avec la nouvelle
structure.

---

## Paramètres

| Paramètre | Requis | Défaut | Description |
|-----------|--------|--------|-------------|
| Connexion DHIS2 (`dhis_con`) | Oui | – | Instance tracker (DHIS2 ≥ 2.38) |
| Programmes tracker (`program_uids`) | Non | les 3 programmes MVE | UID des programmes à extraire |
| Unité d'organisation racine (`org_unit_parent`) | Non | `ymGeqzoPhN3` | Org unit dont on extrait les descendants |
| Événements depuis (`occurred_after`) | Non | – | Fenêtre manuelle : date de survenue minimale (`YYYY-MM-DD`) |
| Événements jusqu'à (`occurred_before`) | Non | – | Fenêtre manuelle : date de survenue maximale (`YYYY-MM-DD`) |
| Rechargement complet (`full_refresh`) | Non | `False` | Ré-extrait tout l'historique et reconstruit les fichiers |
| Reconstruire processed/ sans extraction (`rebuild_processed_only`) | Non | `False` | Réécrit `processed/` depuis `latest/`, sans extraction ni filigrane |

Exemple — tester un seul mois sur un seul programme :

```json
{
  "dhis_con": "<connexion>",
  "program_uids": ["wDFB7FFlYQM"],
  "occurred_after": "2025-09-01",
  "occurred_before": "2025-09-30"
}
```

Le pipeline s'arrête avant toute extraction si une date n'est pas au format
`YYYY-MM-DD`, si un programme est introuvable ou n'est pas un programme tracker.
Un programme sans modification depuis le dernier run n'est pas en échec.

---

## Fonctionnement au quotidien

| Situation | Ce qui se passe |
|---|---|
| Erreur DHIS2 ou run interrompu | Le filigrane n'avance pas ; le run suivant reprend les lots restés dans `_queue/` (et donc les mois à reconstruire) et ré-extrait la même période (sans doublon) |
| Run lancé alors qu'un autre tourne | Avertissement, fin en succès sans rien faire |
| Run tué sans pouvoir se terminer | Le verrou est considéré abandonné après 60 min |
| Manque de mémoire | Le dernier log indique l'étape et la mémoire (`[RAM … Mo, pic … Mo]`) ; réduire `MAX_ROWS_PER_BATCH` (extraction) ou `REBUILD_CHUNK_ROWS` (reconstruction) dans `config.py` |

Chaque étape est journalisée avec la mémoire utilisée, par exemple
`mve_notification : lot 3 : 498211 lignes (61002 événements) -> … [RAM 900 Mo, pic 1400 Mo]`.

---

## Réutilisation pour un autre programme

- Passer ses UID dans `program_uids` (et changer `org_unit_parent` si besoin).
- **Nom court** (dossiers, fichiers, filigrane) : celui de `config.PROGRAMS` si
  l'UID y figure, sinon le nom court DHIS2 normalisé (`"Rougeole - Cas"` →
  `rougeole_cas`). Renommer le programme dans DHIS2 change le dossier : pour
  figer un nom, ajouter l'UID à `config.PROGRAMS`.
- Les colonnes d'attributs dépendent de la **langue** de l'utilisateur de la
  connexion DHIS2 : garder la même connexion d'un run à l'autre.

---

## À savoir

- **Données nominatives** : aucun attribut de la personne n'est exclu ; les
  fichiers peuvent contenir des noms et identifiants. Restreindre l'accès au
  workspace en conséquence.
- Une modification d'une personne ou d'un enrôlement **sans** modification d'un
  de leurs événements est reprise au run incrémental suivant (étape 4b). La v1
  ne la reprend pas : `processed/` peut donc différer de la table v1 sur les
  colonnes de la personne et de l'inscription (v1 périmée).
- Dans DHIS2, modifier un événement met aussi à jour la date de modification de
  sa personne : l'étape 6 reconstruit donc souvent les mois récents.
- Les enrôlements sont filtrés par l'org unit racine (descendants compris).
