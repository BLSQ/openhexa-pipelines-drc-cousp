"""Chemin d'import et faux DHIS2 pour les tests du pipeline.

Le dépôt héberge plusieurs pipelines OpenHexa qui exposent chacun un module
``config`` (importé en nom nu, comme l'exige OpenHexa). On insère ici le dossier
du pipeline en tête de ``sys.path`` pour que ``import config`` / ``import
toolbox`` résolvent bien ce paquet.

À lancer depuis la racine du dépôt :
``python -m pytest dhis2_tracker_extract_v2/tests``.
"""

from __future__ import annotations

import sys
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import pytest

PIPELINE_DIR = Path(__file__).resolve().parents[1]
if str(PIPELINE_DIR) not in sys.path:
    sys.path.insert(0, str(PIPELINE_DIR))


def _ts(value: str) -> datetime:
    return datetime.fromisoformat(value)


@dataclass
class FakeApi:
    """Simule ``tracker.api.get`` pour les endpoints tracker (format >= 2.41).

    ``inclusive`` choisit la sémantique des bornes ``updatedAfter`` /
    ``updatedBefore`` (DHIS2 ne la documente pas).
    """

    events: list[dict] = field(default_factory=list)
    enrollments: list[dict] = field(default_factory=list)
    teis: list[dict] = field(default_factory=list)
    inclusive: bool = True
    calls: list[tuple[str, dict]] = field(default_factory=list)

    def get(self, endpoint: str, params: dict) -> dict:
        """Répond comme ``tracker.api.get`` et mémorise l'appel.

        Returns
        -------
        dict
            Une page de résultats sous la clé de l'endpoint.
        """
        self.calls.append((endpoint, dict(params)))
        key = endpoint.rsplit("/", maxsplit=1)[-1]
        if endpoint == "tracker/events":
            items = self._events(params)
        elif endpoint == "tracker/enrollments":
            items = self._references(self.enrollments, "enrollment", "enrollments", params)
            if params.get("includeDeleted") != "true":
                items = [e for e in items if not e.get("deleted")]
        else:
            items = self._references(self.teis, "trackedEntity", "trackedEntities", params)
        size, page = params["pageSize"], params["page"]
        return {key: items[(page - 1) * size : page * size], "pager": {"page": page}}

    def _events(self, params: dict) -> list[dict]:
        items = list(self.events)
        if params.get("order") == "updatedAt:asc":
            items.sort(key=lambda e: _ts(e["updatedAt"]))
        if params.get("includeDeleted") != "true":
            items = [e for e in items if not e.get("deleted")]
        if params.get("updatedAfter"):
            bound = _ts(params["updatedAfter"])
            items = [e for e in items if self._after(_ts(e["updatedAt"]), bound)]
        if params.get("updatedBefore"):
            bound = _ts(params["updatedBefore"])
            items = [e for e in items if self._after(bound, _ts(e["updatedAt"]))]
        if params.get("occurredAfter"):
            items = [
                e for e in items if e.get("occurredAt") and e["occurredAt"][:10] >= params["occurredAfter"]
            ]
        if params.get("occurredBefore"):
            items = [
                e for e in items if e.get("occurredAt") and e["occurredAt"][:10] <= params["occurredBefore"]
            ]
        return items

    def _references(self, items: list[dict], id_key: str, uid_param: str, params: dict) -> list[dict]:
        """Enrôlements ou TEI : filtre par liste d'UID, sinon par ``updatedAfter``.

        Returns
        -------
        list[dict]
            Éléments retenus.
        """
        if uid_param in params:
            wanted = set(params[uid_param].split(","))
            return [i for i in items if i[id_key] in wanted]
        if params.get("updatedAfter"):
            bound = _ts(params["updatedAfter"])
            return [i for i in items if self._after(_ts(i["updatedAt"]), bound)]
        return list(items)

    def _after(self, value: datetime, bound: datetime) -> bool:
        """``value`` après ``bound`` selon la sémantique choisie (``>=`` ou ``>``).

        Returns
        -------
        bool
            Vrai si ``value`` est après ``bound``.
        """
        return value >= bound if self.inclusive else value > bound


@dataclass
class FakeTracker:
    """Client DHIS2 minimal : une API et une version."""

    api: object
    version: str = "2.41.6"


def make_event(
    uid: str,
    updated: str,
    values: dict[str, str] | None = None,
    tei: str = "t1",
    enrollment: str = "en1",
    created: str = "2026-11-02T08:00:00.000",
    deleted: bool = False,
) -> dict:
    """Événement DHIS2 minimal au format du tracker API.

    Returns
    -------
    dict
        L'événement tel que renvoyé par ``/api/tracker/events``.
    """
    return {
        "event": uid,
        "status": "ACTIVE",
        "program": "P",
        "trackedEntity": tei,
        "programStage": "S1",
        "enrollment": enrollment,
        "orgUnit": "ou1",
        "occurredAt": created,
        "createdAt": created,
        "updatedAt": updated,
        "deleted": deleted,
        "dataValues": [{"dataElement": de, "value": v} for de, v in (values or {}).items()],
    }


@pytest.fixture
def fake_api() -> type[FakeApi]:
    """La classe du faux endpoint tracker.

    Returns
    -------
    type[FakeApi]
        La classe du faux endpoint tracker.
    """
    return FakeApi


@pytest.fixture
def fake_tracker() -> type[FakeTracker]:
    """La classe du faux client DHIS2.

    Returns
    -------
    type[FakeTracker]
        La classe du faux client DHIS2.
    """
    return FakeTracker


@pytest.fixture
def event() -> Callable[..., dict]:
    """La fabrique d'événements.

    Returns
    -------
    Callable[..., dict]
        La fabrique d'événements.
    """
    return make_event
