"""Tests des transformations pures de ``toolbox`` (sans instance DHIS2).

On couvre le décodage ``value_norm`` (option set simple + choix multiples) et
les jointures d'enrichissement, qui portent la logique métier.
"""

from __future__ import annotations

from dataclasses import dataclass

import polars as pl
import pytest

import toolbox


def _stage_de() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "program_stage_id": ["S1", "S1", "S1"],
            "program_stage_name": ["Notif", "Notif", "Notif"],
            "data_element_id": ["de_sexe", "de_signes", "de_temp"],
            "data_element_name": ["Sexe", "Symptômes", "Température"],
            "value_type": ["TEXT", "MULTI_TEXT", "NUMBER"],
            "option_set_id": ["os_sexe", "os_signes", None],
            "option_set_name": ["Sexe", "Symptômes", None],
        }
    )


def _options() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "option_set_id": ["os_sexe", "os_sexe", "os_signes", "os_signes"],
            "option_set_name": ["Sexe", "Sexe", "Symptômes", "Symptômes"],
            "option_id": ["o1", "o2", "o3", "o4"],
            "option_code": ["M", "F", "FIEV", "DIAR"],
            "option_name": ["Masculin", "Féminin", "Fièvre", "Diarrhée"],
        }
    )


def test_build_value_decoder_identifie_multi_text() -> None:
    """Le décodeur repère les data elements MULTI_TEXT et ignore ceux sans option set."""
    de_map, multi = toolbox.build_value_decoder(_stage_de(), _options())
    assert de_map["de_sexe"]["M"] == "Masculin"
    assert "de_signes" in multi
    assert "de_sexe" not in multi
    # Un DE sans option set n'apparaît pas dans la table de décodage.
    assert "de_temp" not in de_map


def test_add_value_norm_decode_simple_et_multi() -> None:
    """value_norm décode les codes simples et multiples, et garde le reste tel quel."""
    de_map, multi = toolbox.build_value_decoder(_stage_de(), _options())
    events = pl.DataFrame(
        {
            "data_element_id": ["de_sexe", "de_signes", "de_temp", "de_sexe"],
            "value": ["M", "FIEV,DIAR", "38.5", None],
        }
    )
    out = toolbox.add_value_norm(events, de_map, multi)["value_norm"].to_list()
    assert out == ["Masculin", "Fièvre, Diarrhée", "38.5", None]


def test_add_value_norm_table_vide() -> None:
    """Une table vide reçoit quand même la colonne value_norm."""
    out = toolbox.add_value_norm(pl.DataFrame(), {}, set())
    assert "value_norm" in out.columns


def test_enrich_events_jointures() -> None:
    """Les jointures ajoutent enrôlement, attributs TEI, libellé DE et niveau géo."""
    events = pl.DataFrame(
        {
            "event_id": ["e1"],
            "enrollment_id": ["enr1"],
            "tracked_entity_id": ["tei1"],
            "program_stage_id": ["S1"],
            "data_element_id": ["de_sexe"],
            "organisation_unit_id": ["ou1"],
            "value": ["M"],
            "value_norm": ["Masculin"],
        }
    )
    enrollments = pl.DataFrame(
        {
            "enrollment_id": ["enr1"],
            "enrolled_at": [pl.datetime(2026, 5, 1)],
            "enrollment_org_unit": ["ou1"],
        }
    )
    tei = pl.DataFrame({"tracked_entity_id": ["tei1"], "num_epid": ["RDC-001"]})
    org_levels = pl.DataFrame({"id": ["ou1"], "level_2_name": ["Nord-Kivu"]})

    out = toolbox.enrich_events(events, enrollments, tei, _stage_de(), org_levels)
    row = out.to_dicts()[0]
    assert row["enrollment_org_unit"] == "ou1"
    assert row["num_epid"] == "RDC-001"
    assert row["data_element_name"] == "Sexe"
    assert row["level_2_name"] == "Nord-Kivu"


class _FakeApi:
    """Simule ``tracker.api.get`` : sert ``data[endpoint]`` filtré et paginé."""

    def __init__(self, data: dict[str, list[dict]], id_keys: dict[str, str]) -> None:
        self.data = data
        self.id_keys = id_keys
        self.calls: list[tuple[str, dict]] = []

    def get(self, endpoint: str, params: dict) -> dict:
        self.calls.append((endpoint, dict(params)))
        key = endpoint.rsplit("/", maxsplit=1)[-1]
        items = self.data[endpoint]
        for name in (key, self.id_keys[endpoint]):
            if name in params:
                # Comme DHIS2 : virgule pour les paramètres >= 2.41, point-virgule avant.
                sep = "," if name == key else ";"
                wanted = set(params[name].split(sep))
                items = [i for i in items if i[self.id_keys[endpoint]] in wanted]
        size, page = params["pageSize"], params["page"]
        return {key: items[(page - 1) * size : page * size], "pager": {"page": page}}


@dataclass
class _FakeTracker:
    api: object
    version: str = "2.41.6"


def _tei(uid: str) -> dict:
    return {
        "trackedEntity": uid,
        "orgUnit": "ou1",
        "createdAt": "2026-01-01T00:00:00",
        "updatedAt": "2026-01-02T00:00:00",
        "attributes": [{"displayName": "Sexe ", "value": "M"}],
    }


def _fake(n: int, version: str = "2.41.6") -> _FakeTracker:
    api = _FakeApi(
        {
            "tracker/trackedEntities": [_tei(f"t{i}") for i in range(n)],
            "tracker/enrollments": [
                {"enrollment": f"e{i}", "enrolledAt": "2026-01-01", "orgUnit": "ou1"} for i in range(n)
            ],
        },
        {"tracker/trackedEntities": "trackedEntity", "tracker/enrollments": "enrollment"},
    )
    return _FakeTracker(api, version)


def test_get_tracked_entities_pagination_complete() -> None:
    """La pagination s'arrête sur la page incomplète, sans requête vide."""
    tracker = _fake(7)
    df = toolbox.get_tracked_entities(tracker, "P", page_size=3)
    assert df.height == 7
    assert df["tracked_entity_id"].n_unique() == 7
    # 3 + 3 + 1 : la page incomplète clôt la boucle, sans requête vide en plus.
    assert [c[1]["page"] for c in tracker.api.calls] == [1, 2, 3]
    assert "Sexe" in df.columns


def test_get_tracked_entities_garde_un_attribut_rare() -> None:
    """Un attribut porté par un seul TEI, loin après les 100 premiers, garde sa colonne et sa valeur."""
    tracker = _fake(150)
    rare = tracker.api.data["tracker/trackedEntities"][-1]
    rare["attributes"].append({"displayName": "MVE - Pays de provenance", "value": "Ouganda"})
    df = toolbox.get_tracked_entities(tracker, "P", page_size=50)
    assert df.height == 150
    assert "MVE - Pays de provenance" in df.columns
    values = df.filter(pl.col("MVE - Pays de provenance").is_not_null())
    assert values.select("tracked_entity_id", "MVE - Pays de provenance").rows() == [("t149", "Ouganda")]


def test_get_tracked_entities_filtre_par_uid_et_par_lots(monkeypatch: pytest.MonkeyPatch) -> None:
    """Les TEI sont demandés par lots d'UID séparés par des virgules (2.41)."""
    monkeypatch.setattr(toolbox.config, "UID_BATCH_SIZE", 2)
    tracker = _fake(10)
    df = toolbox.get_tracked_entities(tracker, "P", tracked_entity_ids=["t1", "t4", "t8"])
    assert sorted(df["tracked_entity_id"].to_list()) == ["t1", "t4", "t8"]
    sent = [c[1]["trackedEntities"] for c in tracker.api.calls]
    assert sent == ["t1,t4", "t8"]


def test_get_enrollments_liste_vide_aucun_appel() -> None:
    """Une liste d'UID vide ne déclenche aucun appel."""
    tracker = _fake(5)
    df = toolbox.get_enrollments(tracker, "P", enrollment_ids=[])
    assert df.is_empty()
    assert tracker.api.calls == []


def test_parametres_avant_2_41() -> None:
    """Avant 2.41 : ouMode, filtre au singulier et séparateur point-virgule."""
    tracker = _fake(5, version="2.40.5")
    df = toolbox.get_enrollments(tracker, "P", enrollment_ids=["e2", "e3"])
    params = tracker.api.calls[0][1]
    assert params["enrollment"] == "e2;e3"
    assert sorted(df["enrollment_id"].to_list()) == ["e2", "e3"]
    assert params["ouMode"] == "DESCENDANTS"
    assert "enrollments" not in params
    assert "orgUnitMode" not in params


def test_parametres_a_partir_de_2_41() -> None:
    """À partir de 2.41 : orgUnitMode, filtre au pluriel et séparateur virgule."""
    tracker = _fake(5)
    df = toolbox.get_enrollments(tracker, "P", enrollment_ids=["e2", "e3"])
    params = tracker.api.calls[0][1]
    assert params["enrollments"] == "e2,e3"
    assert sorted(df["enrollment_id"].to_list()) == ["e2", "e3"]
    assert params["orgUnitMode"] == "DESCENDANTS"


def test_reponse_instances_avant_2_41() -> None:
    """Avant 2.41, la liste est lue sous la clé instances."""

    class _Api:
        def get(self, endpoint: str, params: dict) -> dict:
            return {"instances": [{"event": "ev1", "dataValues": []}], "page": 1}

    tracker = _FakeTracker(_Api(), version="2.39.3")
    df = toolbox.get_events(tracker, "P", page_size=10)
    assert df["event_id"].to_list() == ["ev1"]


def test_check_dhis2_version() -> None:
    """Les versions antérieures à 2.38 ou illisibles sont refusées."""
    assert toolbox.check_dhis2_version(_FakeTracker(None, "2.38.0")) == "2.38.0"
    with pytest.raises(ValueError, match="non prise en charge"):
        toolbox.check_dhis2_version(_FakeTracker(None, "2.37.9"))
    with pytest.raises(ValueError, match="non prise en charge"):
        toolbox.check_dhis2_version(_FakeTracker(None, ""))


def test_slugify() -> None:
    """La fonction slugify normalise accents et séparateurs, et tronque à 47 caractères."""
    assert toolbox.slugify("MVE - Fiche Contacts (Été)") == "mve_fiche_contacts_ete"
    assert len(toolbox.slugify("x" * 100)) == 47


def _programs_tracker(programs: list[dict]) -> _FakeTracker:
    class _Api:
        def get(self, endpoint: str, params: dict) -> dict:
            return {"programs": programs}

    return _FakeTracker(_Api())


def test_get_programs_noms_historiques_et_shortname() -> None:
    """Nom historique de config.PROGRAMS, sinon shortName DHIS2 normalisé."""
    tracker = _programs_tracker(
        [
            {"id": "wDFB7FFlYQM", "name": "x", "programType": "WITH_REGISTRATION"},
            {
                "id": "NEW",
                "name": "Rougeole",
                "shortName": "Rougeole - Cas",
                "programType": "WITH_REGISTRATION",
            },
        ]
    )
    out = toolbox.get_programs(tracker, ["wDFB7FFlYQM", "NEW"])
    assert out == {"wDFB7FFlYQM": "mve_notification", "NEW": "rougeole_cas"}
    assert all(len(name) <= 47 for name in out.values())


def test_get_programs_erreurs() -> None:
    """Un UID introuvable ou un programme événementiel arrête le pipeline."""
    event_program = [{"id": "EV", "name": "Ev", "programType": "WITHOUT_REGISTRATION"}]
    with pytest.raises(ValueError, match="introuvables"):
        toolbox.get_programs(_programs_tracker([]), ["ABSENT"])
    with pytest.raises(ValueError, match="événementiels"):
        toolbox.get_programs(_programs_tracker(event_program), ["EV"])


def test_get_events_pages_schema_fixe_et_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pages converties à schéma fixe, fields restreints et progression logguée."""
    monkeypatch.setattr(toolbox.config, "LOG_EVERY_PAGES", 1)
    pages = [
        # Page 1 : colonnes deleted / trackedEntity entièrement nulles.
        [
            {"event": "ev1", "dataValues": [{"dataElement": "de1", "value": "a"}]},
            {"event": "ev2", "dataValues": []},
        ],
        [
            {
                "event": "ev3",
                "trackedEntity": "t1",
                "deleted": True,
                "occurredAt": "2026-11-01T10:00:00.000",
                "dataValues": [
                    {"dataElement": "de1", "value": "b"},
                    {"dataElement": "de2", "value": "c"},
                ],
            }
        ],
    ]

    class _Api:
        def __init__(self) -> None:
            self.calls: list[dict] = []

        def get(self, endpoint: str, params: dict) -> dict:
            self.calls.append(dict(params))
            return {"events": pages[params["page"] - 1]}

    api = _Api()
    messages: list[str] = []
    df = toolbox.get_events(_FakeTracker(api), "P", page_size=2, log=messages.append)

    assert df.height == 4  # ev1 x1, ev2 sans valeur x1, ev3 x2
    assert df["event_id"].to_list() == ["ev1", "ev2", "ev3", "ev3"]
    assert df["data_element_id"].to_list() == ["de1", None, "de1", "de2"]
    assert df.schema["deleted"] == pl.Boolean
    assert df.schema["occurred_at"] == pl.Datetime
    assert api.calls[0]["fields"] == toolbox.config.EVENT_FIELDS
    assert [c["page"] for c in api.calls] == [1, 2]
    assert messages
    assert "3 événements" in messages[-1]


def test_get_events_aucun_evenement() -> None:
    """Aucun événement : DataFrame vide."""

    class _Api:
        def get(self, endpoint: str, params: dict) -> dict:
            return {"events": []}

    assert toolbox.get_events(_FakeTracker(_Api()), "P").is_empty()


def test_get_enrollments_enrollment_deleted() -> None:
    """Le drapeau deleted des enrôlements est publié dans enrollment_deleted."""
    tracker = _fake(3)
    tracker.api.data["tracker/enrollments"][1]["deleted"] = True
    df = toolbox.get_enrollments(tracker, "P", enrollment_ids=["e0", "e1", "e2"]).sort("enrollment_id")
    params = tracker.api.calls[0][1]
    assert params["includeDeleted"] == "true"
    assert "deleted" in params["fields"]
    assert df.schema["enrollment_deleted"] == pl.Boolean
    assert df["enrollment_deleted"].to_list() == [False, True, False]


def test_get_enrollments_schema_vide_avec_enrollment_deleted() -> None:
    """Sans enrôlement, la table vide porte quand même enrollment_deleted."""
    df = toolbox.get_enrollments(_fake(0), "P", enrollment_ids=["absent"])
    assert df.is_empty()
    assert df.schema["enrollment_deleted"] == pl.Boolean


def test_enrich_events_porte_enrollment_deleted() -> None:
    """L'enrichissement recopie enrollment_deleted sur chaque ligne d'événement."""
    events = pl.DataFrame(
        {
            "event_id": ["e1", "e2"],
            "enrollment_id": ["enr1", "inconnu"],
            "tracked_entity_id": ["tei1", "tei1"],
            "program_stage_id": ["S1", "S1"],
            "data_element_id": ["de_sexe", "de_sexe"],
            "organisation_unit_id": ["ou1", "ou1"],
        }
    )
    enrollments = pl.DataFrame(
        {
            "enrollment_id": ["enr1"],
            "enrolled_at": [None],
            "enrollment_org_unit": ["ou1"],
            "enrollment_deleted": [False],
        }
    )
    out = toolbox.enrich_events(
        events, enrollments, pl.DataFrame(), _stage_de(), pl.DataFrame({"id": ["ou1"]})
    )
    # Enrôlement introuvable : drapeau nul, la ligne sera exclue en aval.
    assert out.sort("event_id")["enrollment_deleted"].to_list() == [False, None]


def test_references_modifiees_envoient_updated_after() -> None:
    """Les références modifiées sont demandées par updatedAfter, sans liste d'UID."""
    tracker = _fake(4)
    df_enrollments, df_tei = toolbox.fetch_updated_references(tracker, "P", "2026-12-24T06:00:12")
    assert df_enrollments.height == df_tei.height == 4
    for endpoint, params in tracker.api.calls:
        assert params["updatedAfter"] == "2026-12-24T06:00:12", endpoint
        assert "trackedEntities" not in params
        assert "enrollments" not in params
    assert tracker.api.calls[0][1]["includeDeleted"] == "true"  # enrôlements supprimés compris


def test_sans_updated_after_parametres_inchanges() -> None:
    """Sans updated_after, les requêtes v1 restent identiques (pas de updatedAfter)."""
    tracker = _fake(3)
    toolbox.get_tracked_entities(tracker, "P", tracked_entity_ids=["t1"])
    toolbox.get_enrollments(tracker, "P", enrollment_ids=["e1"])
    assert all("updatedAfter" not in params for _endpoint, params in tracker.api.calls)
