"""Tests de l'extraction par lots (curseur sur updatedAt)."""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl
import pytest
import toolbox

if TYPE_CHECKING:
    from collections.abc import Callable

    from tests.conftest import FakeApi, FakeTracker


def _ts(i: int) -> str:
    """Horodatage DHIS2 distinct par i (une seconde d'écart).

    Returns
    -------
    str
        L'horodatage au format DHIS2.
    """
    return f"2026-11-10T08:{i // 60:02d}:{i % 60:02d}.000"


def _all_ids(batches: list[pl.DataFrame]) -> list[str]:
    return sorted({e for b in batches for e in b["event_id"].to_list()})


@pytest.mark.parametrize("inclusive", [True, False])
def test_lots_par_points_de_donnees(
    fake_api: type[FakeApi], fake_tracker: type[FakeTracker], event: Callable[..., dict], inclusive: bool
) -> None:
    """Lots bornés en lignes, tous les événements extraits, requêtes toujours en page 1."""
    events = [event(f"e{i:02d}", _ts(i), {"de1": "a", "de2": "b", "de3": "c"}) for i in range(50)]
    api = fake_api(events=events, inclusive=inclusive)
    batches = list(toolbox.iter_event_batches(fake_tracker(api), "P", max_rows=40, page_size=7))

    assert len(batches) >= 3
    assert _all_ids(batches) == sorted(e["event"] for e in events)
    for batch in batches:
        # Une lecture par événement dans un lot (doublons retirés), 3 lignes chacun.
        assert batch.group_by("event_id").len()["len"].max() == 3
        assert batch.height <= 40 + 3 * 7 * 2  # limite + une page + son balayage d'égalité
    cursor_calls = [p for endpoint, p in api.calls if endpoint == "tracker/events" and "order" in p]
    assert all(p["order"] == "updatedAt:asc" for p in cursor_calls)


@pytest.mark.parametrize("inclusive", [True, False])
def test_egalites_d_horodatage(
    fake_api: type[FakeApi], fake_tracker: type[FakeTracker], event: Callable[..., dict], inclusive: bool
) -> None:
    """25 événements au même updatedAt (> une page) : aucun perdu, pas de boucle infinie."""
    same = [event(f"t{i:02d}", "2026-11-10T08:00:00.000", {"de1": "x"}) for i in range(25)]
    others = [event(f"o{i:02d}", _ts(i + 1), {"de1": "y"}) for i in range(10)]
    api = fake_api(events=same + others, inclusive=inclusive)
    batches = list(toolbox.iter_event_batches(fake_tracker(api), "P", max_rows=1_000, page_size=10))

    assert _all_ids(batches) == sorted(e["event"] for e in same + others)
    assert len(api.calls) < 50


def test_filtres_et_depart_du_curseur(
    fake_api: type[FakeApi], fake_tracker: type[FakeTracker], event: Callable[..., dict]
) -> None:
    """Filtre fixe updatedBefore, fenêtre manuelle transmise, départ au filigrane."""
    events = [event(f"e{i}", _ts(i), {"de1": "v"}) for i in range(5)]
    api = fake_api(events=events)
    batches = list(
        toolbox.iter_event_batches(
            fake_tracker(api),
            "P",
            occurred_after="2026-11-01",
            updated_after=_ts(2),
            updated_before=_ts(3),
        )
    )
    # Bornes inclusives dans le faux : e2 et e3.
    assert _all_ids(batches) == ["e2", "e3"]
    params = api.calls[0][1]
    assert params["page"] == 1
    assert params["updatedAfter"] == _ts(2)
    assert params["updatedBefore"] == _ts(3)
    assert params["occurredAfter"] == "2026-11-01"
    assert params["includeDeleted"] == "true"
    assert batches[0].schema["updated_at"] == pl.Datetime


def test_aucun_evenement(fake_api: type[FakeApi], fake_tracker: type[FakeTracker]) -> None:
    """Rien à extraire : aucun lot."""
    assert list(toolbox.iter_event_batches(fake_tracker(fake_api()), "P")) == []


def test_updated_at_manquant(
    fake_api: type[FakeApi], fake_tracker: type[FakeTracker], event: Callable[..., dict]
) -> None:
    """Sans updatedAt sur une page pleine, le curseur ne peut pas avancer."""
    events = [event(f"e{i}", _ts(i)) for i in range(3)]
    for e in events:
        del e["updatedAt"]

    class _Api:
        def get(self, endpoint: str, params: dict) -> dict:
            return {"events": events}

    with pytest.raises(ValueError, match="updatedAt"):
        list(toolbox.iter_event_batches(fake_tracker(_Api()), "P", page_size=3))
