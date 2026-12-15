import pytest

from zones import (ZoneAmbigue, ZoneIntrouvable, charger_zones, normaliser,
                   trouver_zone)


@pytest.fixture(scope="module")
def zones():
    return charger_zones()


def test_referentiel_complet(zones):
    assert len(zones) == 265
    assert zones["LocationID"].min() == 1
    assert zones["LocationID"].max() == 265


def test_normaliser():
    assert normaliser("  JFK   Airport ") == "jfk airport"
    assert normaliser("Élmhurst") == "elmhurst"


def test_zone_par_nom(zones):
    zone = trouver_zone(zones, "JFK Airport")
    assert zone == {"id": 132, "zone": "JFK Airport",
                    "arrondissement": "Queens"}


def test_zone_par_nom_sans_casse(zones):
    assert trouver_zone(zones, "midtown center")["id"] == 161


def test_zone_par_numero(zones):
    assert trouver_zone(zones, "138")["zone"] == "LaGuardia Airport"


def test_zone_inconnue(zones):
    with pytest.raises(ZoneIntrouvable):
        trouver_zone(zones, "Paris")
    with pytest.raises(ZoneIntrouvable):
        trouver_zone(zones, "999")


def test_zone_ambigue(zones):
    # deux zones s'appellent Corona (56 et 57)
    with pytest.raises(ZoneAmbigue, match="56, 57"):
        trouver_zone(zones, "Corona")
    assert trouver_zone(zones, "56")["zone"] == "Corona"


def test_zone_264_na_lue_comme_texte(zones):
    # sans keep_default_na, pandas lirait "N/A" comme une valeur manquante
    assert trouver_zone(zones, "264")["zone"] == "N/A"
