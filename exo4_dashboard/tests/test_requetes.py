"""Tests de la construction des filtres SQL (sans base de donnees)."""
from datetime import date

import pytest

from requetes import cle_date, construire_filtre, date_depuis_cle


def test_cle_date_aller_retour():
    """La cle AAAAMMJJ correspond a dw.dim_date et se reconvertit."""
    jour = date(2026, 1, 5)
    assert cle_date(jour) == 20260105
    assert date_depuis_cle(20260105) == jour
    assert date_depuis_cle(None) is None


def test_filtre_sans_arrondissement():
    """Sans arrondissement, seuls la periode et les statuts filtrent."""
    clause, params, listes = construire_filtre(
        date(2026, 1, 1), date(2026, 1, 31), ("VALIDE",), ())
    assert "borough_name" not in clause
    assert params == {"debut": 20260101, "fin": 20260131,
                      "statuts": ["VALIDE"]}
    assert listes == ["statuts"]


def test_filtre_avec_arrondissements():
    """Les arrondissements sont passes en parametre, jamais concatenes."""
    clause, params, listes = construire_filtre(
        date(2026, 1, 1), date(2026, 1, 2), ("VALIDE", "A_VERIFIER"),
        ("Manhattan", "Queens'; DROP TABLE dw.fact_trip; --"))
    assert ":arrondissements" in clause
    assert "DROP" not in clause
    assert params["arrondissements"][0] == "Manhattan"
    assert listes == ["statuts", "arrondissements"]


def test_periode_inversee_refusee():
    """Une date de debut apres la date de fin est refusee."""
    with pytest.raises(ValueError):
        construire_filtre(date(2026, 2, 1), date(2026, 1, 1), ("VALIDE",), ())


def test_statut_inconnu_refuse():
    """Le statut REJETE n'existe pas dans le Data Warehouse."""
    with pytest.raises(ValueError):
        construire_filtre(date(2026, 1, 1), date(2026, 1, 2), ("REJETE",), ())
