# Décisions de conception — `dhis2_tracker_extract_v2`

Pourquoi le pipeline est construit ainsi. Chaque entrée : le choix, la raison,
ce qui a été écarté. Avant de remettre une décision en cause, vérifier qu'elle ne
casse pas la parité avec la v1 (`tests/test_parity.py`).

## Contexte

La v1 (`dhis2_tracker_extract/`) charge tout l'incrément en mémoire (toutes les
pages d'événements → enrôlements → TEI → décodage → jointures) avant d'écrire en
base. Un premier run, un `full_refresh` ou une mise à jour en masse dans DHIS2
dépasse la mémoire du pod, et un échec perd tout le travail. La pagination
profonde est lente et peut sauter un enregistrement si les données changent
pendant la lecture.

La v2 vise : mémoire bornée, extraction séparée de l'enrichissement, copies
brutes conservées, **même contenu que la v1**, exécution en parallèle de la v1
pour comparaison.

| | v1 | v2 |
|---|---|---|
| Sortie | une table en base par programme | parquet mensuels par programme |
| Mémoire | tout l'incrément | lots de `MAX_ROWS_PER_BATCH` points de données |
| Pagination | `page=1..n` | curseur `updatedAt`, toujours `page=1` |
| Données brutes | non conservées | `data/raw/` (supprimés compris) |
| Filigrane | table `dhis2_extract_state` | `state/watermarks.json` |
| Crash | travail perdu | lots extraits repris |
| Runs simultanés | possibles | verrou |

## D1 — Fichiers uniquement

**Choix** : aucune écriture en base ni dataset ; parquet dans les fichiers du
workspace.
**Raison** : tourner à côté de la v1 sans risque pour ses tables ; garder les
copies brutes.

## D2 — Lots par nombre de points de données, pas par dates

**Choix** : un lot se ferme à `MAX_ROWS_PER_BATCH` lignes longues.
**Raison** : la mémoire dépend du nombre de lignes, pas de la durée couverte ;
une fenêtre de dates peut contenir 10 lignes ou 3 millions (import en masse).
**Écarté** : découpage en fenêtres de dates (taille imprévisible, cas des
fenêtres trop petites à gérer) ; découpage par mois de création (impossible, cf. D4).

## D3 — Curseur sur `updatedAt` (keyset), toujours `page=1`

**Choix** : `order=updatedAt:asc`, `updatedAfter=<curseur>`, balayage ±1 ms des
égalités, `updatedBefore=<début du run>`.
**Raison** : pas de pagination profonde (lente) ; aucun saut si des données
changent pendant la lecture (un événement modifié sort de la plage au lieu de
décaler les pages) ; le balayage d'égalité évite pertes et boucles infinies
quelle que soit la sémantique des bornes DHIS2 (non documentée).
**Conséquence** : un événement modifié pendant le run est pris au run suivant
(la v1 n'avait pas de borne haute).

## D4 — Mois de `created_at` comme unité de stockage

**Choix** : fichiers mensuels par mois de création ; `unknown` si nul.
**Raison** : `createdAt` ne change jamais → un enregistrement reste dans le même
fichier, la fusion est locale à un mois.
**Contrainte DHIS2** : pas de filtre `createdAfter`/`createdBefore` sur
`/tracker/events` (doc 2.41) ; le mois ne peut donc pas servir à découper
l'extraction, seulement le stockage.

## D5 — Enrichissement par lot avec ses propres références (parité v1)

**Choix** : chaque lot est enrichi avec les enrôlements et TEI récupérés **avec
lui**, par les fonctions v1 inchangées, puis fusionné par `event_id`.
**Raison** : reproduire exactement la v1, y compris sa limite : une modification
d'attribut TEI sans modification d'événement n'est pas propagée.
**Écarté** : enrichir depuis `compiled/` (TEI toujours à jour) — meilleur, mais
diverge de la v1 ; envisageable une fois la v1 retirée (ajouter alors
`trackedEntities?updatedAfter`).

## D6 — Règle de fusion = upsert v1

**Choix** : pour chaque `event_id` du lot, toutes les anciennes lignes sont
remplacées ; lignes d'un événement ou enrôlement supprimé retirées (nuls =
faux) ; drapeaux non écrits dans `processed/`. En cas de doublon entre lots, le
fichier le plus récent gagne.
**Raison** : identique à `db_operations.upsert_events` de la v1.

## D7 — Étape 5 avant étape 6 ; `retrieved/` comme file d'attente

**Choix** : enrichir depuis `retrieved/`, puis compiler, puis supprimer
`retrieved/`. Les lots restés après un crash sont traités en premier.
**Raison** : D5 exige les références propres à chaque lot, disponibles seulement
dans `retrieved/`. Le filigrane n'avançant qu'après succès, la plage est
ré-extraite au run suivant ; la fusion étant idempotente, c'est sans effet.

## D8 — Supprimés gardés dans `compiled/`, retirés de `processed/`

**Raison** : `compiled/` est l'archive brute (traçabilité des suppressions) ;
`processed/` doit égaler la table v1, qui ne contient que les lignes actives.

## D9 — `full_refresh` : reconstruire à côté, puis échanger

**Choix** : reconstruction dans `data/_rebuild/<programme>/`, échange fichier
par fichier après succès.
**Raison** : les fichiers vivants sont lus par d'autres pipelines ; ne jamais les
vider d'avance. Un échec les laisse intacts. L'échange fichier par fichier évite
les renommages de dossiers, peu fiables sur le montage du bucket.
**Écarté** : supprimer les dossiers du programme avant de ré-extraire.

## D10 — Filigrane JSON, écrit après succès, jamais en fenêtre manuelle

**Choix** : `state/watermarks.json`, valeur = début du run (UTC).
**Raison** : ne pas dépendre de la base (D1) ; même sémantique que la v1.

## D11 — Verrou avec battement ; run concurrent = succès

**Choix** : `state/run.lock`, battement après chaque lot, mort après 60 min ; un
run qui trouve un verrou actif s'arrête **en succès** avec un avertissement.
**Raison** : un run planifié (toutes les 3 h) peut tomber pendant un long
rechargement ; ce n'est pas une erreur. Le battement évite un verrou bloqué à
vie après un pod tué.
**Limites connues** : battement seulement à l'étape 4 (une fusion de plus de
60 min pourrait laisser un autre run prendre le verrou) ; `release()` ne vérifie
pas le propriétaire ; lecture puis écriture non atomique. Correctifs simples si
nécessaire : battement pendant les fusions, vérification du `run_id`.

## D12 — Un programme en échec n'arrête pas les autres

**Choix** : chaque programme dans son propre bloc ; `RuntimeError` en fin de run
avec la liste des échecs.
**Raison** : programmes indépendants ; un échec ne doit pas retarder les autres.

## D13 — Contrats sur les colonnes de base seulement

**Choix** : `contracts.py` fixe les types des colonnes de base (= types des
tables v1) ; toute autre colonne est acceptée en `String`.
**Raison** : les attributs TEI et niveaux géographiques varient d'un programme et
d'une époque à l'autre ; les figer casserait le pipeline à chaque nouvel attribut.
Une colonne nouvelle est nulle dans les anciens fichiers (comme
`ALTER TABLE ADD COLUMN` en v1) ; une colonne obsolète disparaît au prochain
`full_refresh`.

## D14 — Métadonnées écrasées à chaque run

**Raison** : elles décrivent l'état courant de l'instance ; aucun historique utile.

## D15 — Dossier racine propre à la v2

**Choix** : `BASE_DIR = "pipelines/dhis2_tracker_extract_v2"`, en dur dans
`config.py`.
**Raison** : ne pas mélanger les sorties v2 avec les anciens dossiers de test v1
(`pipelines/dhis2_tracker_extract/<date>/`). Le chemin ne peut pas venir du nom du
dossier de code : sur OpenHexa, le code s'exécute depuis un dossier générique
`./pipeline/`.

## Conversion des dates texte

`toolbox.py` convertit les dates DHIS2 par `.cast(pl.Datetime, strict=False)`,
déprécié dans Polars 2.0 (avertissements dans les tests). **Conservé** : la v1
fait de même, et `.str.to_datetime()` infère un seul format par colonne, ce qui
pourrait produire des nuls si DHIS2 mélange les formats (`…T08:00:00.000`,
`…T08:00:00`, `2026-11-02`). `requirements.txt` borne `polars<2`. À traiter
avec la v1 lors du passage à Polars 2, avec un format explicite.

## Points ouverts

- Vérifier sur l'instance : tri `order=updatedAt:asc`, millisecondes dans
  `updatedAfter`, bornes inclusives ou exclusives.
- Ajuster `MAX_ROWS_PER_BATCH` d'après les logs mémoire du premier backfill.
