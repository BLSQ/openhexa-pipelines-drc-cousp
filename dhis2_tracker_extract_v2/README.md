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

Le pipeline part des **événements**, puis ne va chercher que les enrôlements et
personnes **référencés par ces événements**. Le résultat est au **format long** :
une ligne par couple (événement × data element), complétée des colonnes de la
personne, de l'inscription et de la géographie.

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
    P4["4 · Extraction par lots<br/>→ raw/…/retrieved/"]
    P5["5 · Enrichissement<br/>→ processed/"]
    P6["6 · Compilation<br/>retrieved/ → raw/…/compiled/"]
    P7["7 · Filigrane"]
    FIN["Fin<br/>en échec si un programme a échoué"]

    P1 --> P2 --> P3 --> L
    L -- oui --> W
    L -- non --> LOOP --> P4 --> P5 --> P6 --> P7 --> LOOP
    LOOP -- terminé --> FIN
```

| # | Étape | Ce qu'elle fait |
|---|---|---|
| 1 | Paramètres | Valide les dates, choisit le mode (voir [Modes](#modes-dexécution)), note l'heure de début du run |
| 2 | Connexion | Ouvre la connexion DHIS2 et lit la version de l'instance |
| 3 | Métadonnées | Data elements, option sets, org units → `metadata/*.parquet` (écrasés à chaque run) |
| 4 | Extraction | Récupère les événements modifiés **par lots** ; 3 fichiers par lot dans `retrieved/` |
| 5 | Enrichissement | Décode et joint chaque lot, puis met à jour les fichiers mensuels de `processed/` |
| 6 | Compilation | Met à jour les fichiers mensuels bruts de `compiled/`, puis vide `retrieved/` |
| 7 | Filigrane | Enregistre l'heure de début du run comme point de départ du prochain |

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
  événement × data element, 500 000 par défaut), quelle que soit la période
  couverte : la mémoire reste bornée même pour un historique de plusieurs années.
- Pour chaque lot, les **enrôlements** et **personnes** référencés sont
  récupérés ; les trois fichiers portent le même nom
  (`<programme>_<début du run>_b001.parquet`).
- Les événements et enrôlements **supprimés** dans DHIS2 sont aussi récupérés,
  pour pouvoir les retirer à l'étape 5.
- Un événement modifié **pendant** le run est récupéré au run suivant.

---

## Étape 5 — Enrichissement et mise à jour de `processed/`

```mermaid
%%{init: {"theme": "neutral", "themeVariables": {"fontFamily": "Barlow", "fontSize": "12px"}}}%%
flowchart LR
    R["lot<br/>événements + enrôlements + personnes"]
    D["décode les codes<br/>→ value_norm"]
    J["ajoute inscription, personne,<br/>libellés, niveaux géo"]
    M["met à jour les mois<br/>concernés"]
    O["processed/2026-11.parquet<br/>processed/2026-12.parquet …"]
    R --> D --> J --> M --> O
```

**Règle de mise à jour** : pour chaque événement présent dans les nouveaux lots,
**toutes** ses anciennes lignes sont remplacées par **toutes** ses nouvelles
lignes ; un événement (ou son enrôlement) supprimé dans DHIS2 n'a plus de ligne.

```
processed/2026-11 (avant)          nouveau lot                      processed/2026-11 (après)
event  data_element  value         event  data_element  value  supp.   event  data_element  value
e1     temperature   38            e1     temperature   39     non     e1     temperature   39
e1     toux          oui           e2     fievre        oui    OUI     e3     sexe          F
e2     fievre        oui                                               e9     age           34
e3     sexe          F             e9     age           34     non
```

`e1` modifié (la donnée « toux » retirée disparaît aussi) · `e2` supprimé →
retiré · `e3` absent du lot → inchangé · `e9` nouveau → ajouté.

Les fichiers sont **mensuels par mois de création** (`created_at`) : la date de
création ne change jamais, un événement reste donc toujours dans le même
fichier. Sans date de création → `unknown.parquet`.

---

## Étape 6 — Compilation des données brutes

Même mise à jour par mois pour les trois types bruts (événements, enrôlements,
personnes), mais **les supprimés sont gardés** avec un drapeau `deleted` :
`compiled/` est l'archive de la dernière version brute de chaque enregistrement.
Ensuite `retrieved/` est vidé.

---

## Étape 7 — Filigrane et modes d'exécution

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
    Q1{"occurred_after ou<br/>occurred_before rempli ?"}
    Q2{"full_refresh ?"}
    Q3{"filigrane existant ?"}
    M1["<b>Fenêtre manuelle</b><br/>filtre sur la date de survenue<br/>filigrane ni lu ni écrit"]
    M2["<b>Rechargement complet</b><br/>tout l'historique,<br/>reconstruit à côté puis échangé"]
    M3["<b>Incrémental</b><br/>depuis le filigrane"]
    M4["<b>Première exécution</b><br/>tout l'historique"]
    Q1 -- oui --> M1
    Q1 -- non --> Q2
    Q2 -- oui --> M2
    Q2 -- non --> Q3
    Q3 -- oui --> M3
    Q3 -- non --> M4
```

| Mode | Ce qui est extrait | Filigrane |
|---|---|---|
| Première exécution | tout l'historique | écrit |
| Incrémental | modifié depuis le filigrane | écrit |
| Fenêtre manuelle | événements survenus dans la fenêtre | ni lu ni écrit |
| Rechargement complet (`full_refresh`) | tout l'historique | écrit |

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
    ├── raw/<programme>/
    │   ├── events/
    │   │   ├── retrieved/        lots du run en cours (vide après un run réussi)
    │   │   └── compiled/         2026-11.parquet, 2026-12.parquet…
    │   ├── enrollments/          idem
    │   └── tracked_entities/     idem
    ├── processed/<programme>/    2026-11.parquet, 2026-12.parquet…   ← table d'analyse
    └── _rebuild/<programme>/     seulement pendant un full_refresh
```

| Dossier | Contenu | Supprimés DHIS2 |
|---|---|---|
| `raw/…/compiled/` | dernière version brute de chaque enregistrement | gardés (drapeau) |
| `processed/` | table longue enrichie, prête pour l'analyse | retirés |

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

Les attributs de la personne sont nommés d'après leur libellé DHIS2 : un nouvel
attribut ajoute une colonne (vide dans les mois plus anciens).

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
| Erreur DHIS2 ou run interrompu | Le filigrane n'avance pas ; le run suivant reprend les lots déjà récupérés et ré-extrait la même période (sans doublon) |
| Run lancé alors qu'un autre tourne | Avertissement, fin en succès sans rien faire |
| Run tué sans pouvoir se terminer | Le verrou est considéré abandonné après 60 min |
| Manque de mémoire | Le dernier log indique l'étape et la mémoire (`[RAM … Mo, pic … Mo]`) ; réduire `MAX_ROWS_PER_BATCH` dans `config.py` |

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
- Une modification d'un attribut de la personne **sans** modification d'un de ses
  événements n'est pas reprise : ses lignes gardent l'ancienne valeur jusqu'à la
  prochaine modification d'un événement ou un `full_refresh`.
- Les enrôlements sont filtrés par l'org unit racine (descendants compris).
