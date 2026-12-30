# Décisions de conception — `dhis2_tracker_extract_v2`

Pourquoi le pipeline est construit ainsi. Chaque entrée : le choix, la raison,
ce qui a été écarté. Avant de remettre une décision en cause, vérifier qu'elle ne
casse pas les scénarios de bout en bout (`tests/test_pipeline.py`,
`test_scenario_*`), qui fixent le comportement attendu.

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
| Données brutes | non conservées | `data/latest/` (supprimés compris) |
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

## D5 — Enrichissement par lot avec ses propres références (parité v1) — *remplacée par D16*

**Choix (ancien)** : chaque lot est enrichi avec les enrôlements et TEI récupérés **avec
lui**, par les fonctions v1 inchangées, puis fusionné par `event_id`.
**Raison** : reproduire exactement la v1, y compris sa limite : une modification
d'attribut TEI sans modification d'événement n'est pas propagée.
**Écarté** : enrichir depuis `latest/` (TEI toujours à jour) — meilleur, mais
diverge de la v1 ; envisageable une fois la v1 retirée (ajouter alors
`trackedEntities?updatedAfter`).

## D6 — Règle de fusion = upsert v1

**Choix** : pour chaque clé du lot, toutes les anciennes lignes sont remplacées
dans `latest/` ; en cas de doublon entre lots, le fichier le plus récent
gagne. Dans `processed/` (reconstruit, D16), les lignes d'un événement ou
enrôlement supprimé sont retirées (nuls = faux) et les drapeaux ne sont pas
écrits.
**Raison** : identique à `db_operations.upsert_events` de la v1.

## D7 — Compiler, puis reconstruire ; `_queue/` vidé en dernier

**Choix** : compiler `_queue/` dans `latest/` (étape 5), reconstruire les
mois concernés de `processed/` (étape 6), **puis** vider `_queue/` (étape 7).
Les lots restés après un crash sont refusionnés et leurs mois reconstruits au
run suivant.
**Raison** : la file désigne les mois à reconstruire ; la vider avant l'étape 6
perdrait cette information en cas d'arrêt. Le filigrane n'avançant qu'après
succès, la plage est ré-extraite au run suivant ; la fusion étant idempotente,
c'est sans effet.
**Écarté** : un fichier d'état « mois en attente » (une source de vérité de
plus, à tenir cohérente avec la file).

## D8 — Supprimés gardés dans `latest/`, retirés de `processed/`

**Raison** : `latest/` est l'archive brute (traçabilité des suppressions) ;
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
**Limites connues** : battement après chaque lot extrait, après l'étape 4b et
après chaque mois reconstruit, mais pas pendant la compilation (une fusion de
plus de 60 min pourrait laisser un autre run prendre le verrou) ; `release()`
ne vérifie pas le propriétaire ; lecture puis écriture non atomique. Correctifs
simples si nécessaire : battement pendant les fusions, vérification du `run_id`.

## D12 — Un programme en échec n'arrête pas les autres

**Choix** : chaque programme dans son propre bloc ; `RuntimeError` en fin de run
avec la liste des échecs.
**Raison** : programmes indépendants ; un échec ne doit pas retarder les autres.

## D13 — Contrats sur les colonnes de base seulement

**Choix** : `contracts.py` fixe les types des colonnes de base (= types des
tables v1) ; toute autre colonne est acceptée en `String`.
**Raison** : les attributs TEI et niveaux géographiques varient d'un programme et
d'une époque à l'autre ; les figer casserait le pipeline à chaque nouvel attribut.
Une colonne nouvelle est nulle dans les fichiers pas encore reconstruits (comme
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

## D16 — `processed/` reconstruit depuis `latest/` (références à jour)

**Choix** : `processed/` est une table **dérivée** de `latest/`. Chaque run
compile la file, puis réécrit en entier les mois concernés de `processed/` à
partir du même mois de `latest/events`, joint à **tous** les enrôlements et
TEI compilés (chargés une fois par programme). En incrémental, l'étape 4b met
aussi en file les enrôlements et TEI modifiés depuis le filigrane
(`updatedAfter`), même sans modification d'événement. Les mois concernés sont
ceux des événements de la file et ceux qui contiennent un événement lié à une
référence de la file. Un mois est traité par morceaux de `REBUILD_CHUNK_ROWS`
lignes, réunis en flux. Paramètre `rebuild_processed_only` : reconstruit tous
les mois sans extraction (changement de libellés ou de hiérarchie).
**Raison** : une correction d'attribut TEI, un enrôlement clôturé ou supprimé
sans modification d'événement n'étaient jamais propagés (limite de la v1,
reproduite par D5) : la comparaison en production montrait des écarts
`updated_at_tei` et attributs sur les mois récents, et des événements gardés
alors que leur enrôlement est supprimé. `processed/` garde le format attendu par
les analyses (une table longue par mois), sans jointure à faire en aval. Les
fonctions v1 d'enrichissement sont réutilisées telles quelles ; seules leurs
entrées changent.
**Conséquences** :
- même contenu d'événements que la v1 ; écart **voulu** sur les colonnes
  d'enrôlement et de TEI (v1 périmée), couvert par
  `test_scenario_references_modifiees_sans_evenement` et séparé dans
  `scripts/compare_with_v1.py` ;
- chaque mois reconstruit porte toutes les colonnes d'attributs connues ; si
  cette structure change (nouvel attribut, nouveau niveau géographique), les
  autres mois de `processed/` au schéma différent sont reconstruits dans le
  même run : tous les fichiers mensuels gardent le même schéma (D18) ;
- DHIS2 met à jour `updatedAt` d'un TEI quand un de ses événements change : les
  mois récents sont reconstruits à presque chaque run ;
- après déploiement, un `full_refresh` est nécessaire pour rafraîchir les
  références déjà compilées (l'étape 4b ne voit que les modifications
  postérieures au filigrane).
**Écarté** :
- table TEI séparée, jointe à la lecture (format v1 perdu, jointure à
  reporter dans chaque analyse) ;
- `full_refresh` périodique seul (références périmées jusqu'à une semaine) ;
- références de `latest/` en un seul fichier par type (la lecture de tous les
  mois une fois par programme suffit ; garde `merge_into_monthly` tel quel).

## D17 — Arborescence : un dossier par rôle, puis par programme

**Choix** : `data/processed/<p>/` (données finales), `data/latest/<p>/<kind>/`
(archive brute), `data/_queue/<p>/<kind>/` (file d'attente),
`data/_rebuild/<p>/{processed,latest}/` (rechargement en cours). Si
`latest/<p>/events` est vide, le filigrane est ignoré (tout l'historique).
**Raison** : `processed/<p>/` reste le point d'entrée des analyses ; le nom
`compiled` laissait croire à des données traitées ; le programme est au même
niveau partout ; le préfixe `_` signale les dossiers internes ; `_rebuild/`
ne répète plus le nom du programme. Le garde-fou protège `processed/` si les
dossiers sont supprimés sans `state/watermarks.json`.
**Écarté** : tout regrouper sous `data/<p>/` (perd `processed/` comme dossier
unique des données finales).
**Migration** : supprimer l'ancienne arborescence (`data/raw/`, `data/processed/`,
`data/_rebuild/`) et `state/watermarks.json`, puis lancer un run.

## D18 — Même structure pour tous les mois ; colonnes jamais retirées en incrémental

**Choix** : après les mois concernés, l'étape 6 reconstruit aussi tout autre
mois de `processed/` dont le schéma (noms et types de colonnes) diffère des mois
reconstruits. Une colonne d'attribut n'est jamais retirée par un run
incrémental : un attribut retiré dans DHIS2 (ou dont toutes les valeurs sont
effacées) garde sa colonne, vide pour les TEI rechargés depuis, ancienne valeur
pour les autres. Seul un `full_refresh` (qui reconstruit `latest/` à partir de
rien) la retire, de tous les mois à la fois.
**Raison** : les fichiers mensuels se réunissent en une seule table sans écart
de colonnes ; une colonne qui disparaît d'un run à l'autre casserait les
analyses et tableaux de bord qui la lisent. Le contrôle ne lit que les
en-têtes parquet (coût négligeable) ; une reconstruction complète n'a lieu que
lorsque la structure change.
**Fonctionnement** : la fusion de `latest/tracked_entities` concatène en
diagonale les lignes gardées et les nouvelles, ce qui garde la colonne même si
toutes les lignes d'un mois sont remplacées.
**Écarté** : retirer en incrémental les colonnes devenues entièrement vides
(structure instable, colonnes qui disparaissent sans avertissement) ;
reconstruire tous les mois à chaque run (coût inutile quand la structure ne
change pas).

## D19 — Tests : comportement attendu explicite, sans comparaison avec la v1

**Choix** : les scénarios de bout en bout (`tests/test_pipeline.py`,
`test_scenario_*`) lancent les étapes sur un faux DHIS2 et vérifient
explicitement le résultat dans `processed/` : événements présents, valeurs
décodées, colonnes d'enrôlement et de personne, supprimés écartés, archive
brute, filigrane. Aucun test ne charge le code de la v1.
**Raison** : la v1 sera supprimée ; un test qui compare à la v1 serait alors
ignoré ou en échec, et le comportement attendu ne serait écrit nulle part. Un
résultat attendu explicite reste valable sans la v1 et documente la règle.
**Écarté** : `tests/test_parity.py`, qui chargeait `../dhis2_tracker_extract/toolbox.py`
et comparait les deux sorties ligne à ligne (supprimé). La comparaison avec
la v1 se fait en production, le temps de la migration, avec
`scripts/compare_with_v1.py`.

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
- `MAX_ROWS_PER_BATCH` porté à 1 000 000 et `REBUILD_CHUNK_ROWS` fixé à
  3 000 000 d'après le premier backfill (~2 Go par million de lignes à
  l'enrichissement, pod de 30 Go) : à confirmer avec les logs `[RAM …]`, et
  vérifier que 30 Go est bien la limite du pod **pipeline**.
- Vérifier sur l'instance le volume de `trackedEntities?updatedAfter=` sur un
  run incrémental, et que la suppression d'un TEI supprime bien ses
  enrôlements et événements (seuls ceux-ci sont ramenés supprimés).
