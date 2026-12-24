# CLAUDE.md — `dhis2_tracker_extract_v2`

Pipeline OpenHexa qui extrait les programmes tracker MVE de DHIS2 par lots et
les écrit en parquet mensuels (bruts et enrichis). Fonctionnement : `README.md`.
Détails techniques : `docs/architecture.md`. Raisons des choix :
`docs/decisions.md` (à lire avant de remettre une décision en cause).

## Règles

- **Fichiers uniquement** : aucune écriture en base, aucun dataset. Ne jamais
  toucher aux tables v1 (`mve_*_events`) ni à `dhis2_extract_state`.
- **Parité avec la v1** (`../dhis2_tracker_extract/`) : `processed/` doit
  reproduire la table v1 ligne à ligne. Ne pas modifier les fonctions v1 de
  `toolbox.py` (`get_enrollments`, `get_tracked_entities`, `add_value_norm`,
  `enrich_events`, décodeur) sans que `tests/test_parity.py` passe.
- **Ne jamais pousser** sur le pipeline `dhis2-extract-events` (v1 en production).
- `@parameter(default=...)` : valeur **littérale** uniquement (le push lit les
  décorateurs sans exécuter le code). L'org unit racine est dans `config.py`
  **et** dans le décorateur.
- `workspace.yaml` contient des identifiants : ne jamais l'afficher ni le committer.
- Imports en nom nu (`import config`, `import toolbox`) : OpenHexa exécute
  `pipeline.py` depuis son dossier. Pas de `__init__.py` à la racine du pipeline.
- Toute écriture passe par `storage.write_parquet_atomic` et
  `contracts.enforce_schema`, sous `workspace.files_path / config.BASE_DIR`.

## Tests

```bash
# depuis la racine du dépôt — suite lancée seule (pas avec la v1 : les modules
# `config` / `toolbox` en nom nu se masquent mutuellement)
python -m pytest dhis2_tracker_extract_v2/tests
ruff check --config pyproject.toml dhis2_tracker_extract_v2
ruff format --config pyproject.toml dhis2_tracker_extract_v2
```

`DeprecationWarning: Casting from String to DateTime` est attendu (voir
`docs/decisions.md`) ; ne pas le corriger isolément de la v1.

## Code Style

- Line length: 110 characters (ruff enforced)
- Python 3.11+ (`requires-python = ">=3.11"`), polars 1.x (`<2`)
- Ruff rules enabled: F, E, I, D, UP, ANN, B, A, COM, FA, PT, Q, RET, SIM, PTH,
  NPY, PD, N, DOC, PLC, PLE, PLW, RUF, in preview mode (see `../pyproject.toml`)
- **Docstrings:** numpy style, in French. Every function/method docstring
  follows a standard structure — a brief one-line description, a `Parameters`
  section briefly describing each parameter, and a `Returns` section if the
  function returns a value (`Yields` for generators).
- Logs and user-facing messages in French; `from __future__ import annotations`
  at the top of every module.
