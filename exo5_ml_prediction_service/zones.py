import os
import unicodedata
from pathlib import Path

import pandas as pd

# referentiel officiel des zones, deja utilise par l'exercice 3
CHEMIN_ZONES = os.getenv(
    "ZONES_CSV",
    str(Path(__file__).resolve().parent.parent
        / "exo3_sql_olap" / "taxi_zone_lookup.csv"),
)


class ZoneIntrouvable(ValueError):
    """Aucune zone ne correspond au texte donne."""


class ZoneAmbigue(ValueError):
    """Plusieurs zones portent le meme nom."""


def normaliser(texte):
    """Met un nom de zone en minuscules, sans accents ni espaces en trop.

    Parameters
    ----------
    texte : str
        Le nom tape par l'utilisateur.

    Returns
    -------
    str
        Le nom normalise, pour comparer sans tenir compte de la casse.

    """
    texte = unicodedata.normalize("NFKD", str(texte))
    texte = "".join(c for c in texte if not unicodedata.combining(c))
    return " ".join(texte.lower().split())


def charger_zones(chemin=CHEMIN_ZONES):
    """Charge le fichier taxi_zone_lookup.csv.

    Parameters
    ----------
    chemin : str
        Chemin du fichier CSV des zones.

    Returns
    -------
    pandas.DataFrame
        Les colonnes LocationID, Borough, Zone et service_zone.

    """
    zones = pd.read_csv(chemin, keep_default_na=False)
    zones["nom_normalise"] = zones["Zone"].map(normaliser)
    return zones


def trouver_zone(zones, texte):
    """Retrouve une zone a partir de son nom ou de son numero.

    Parameters
    ----------
    zones : pandas.DataFrame
        Le referentiel renvoye par charger_zones.
    texte : str
        Un nom de zone (ex. "JFK Airport", sans tenir compte de la casse)
        ou un numero de zone (ex. "132").

    Returns
    -------
    dict
        L'identifiant, le nom et l'arrondissement de la zone.

    Raises
    ------
    ZoneIntrouvable
        Si aucune zone ne correspond.
    ZoneAmbigue
        Si plusieurs zones portent ce nom (ex. "Corona").

    """
    texte = str(texte).strip()
    if texte.isdigit():
        trouvees = zones[zones["LocationID"] == int(texte)]
    else:
        trouvees = zones[zones["nom_normalise"] == normaliser(texte)]

    if trouvees.empty:
        raise ZoneIntrouvable(f"Zone inconnue : {texte}")
    if len(trouvees) > 1:
        ids = ", ".join(str(i) for i in trouvees["LocationID"])
        raise ZoneAmbigue(
            f"Plusieurs zones s'appellent {texte}, "
            f"donner plutot le numero : {ids}"
        )

    zone = trouvees.iloc[0]
    return {
        "id": int(zone["LocationID"]),
        "zone": zone["Zone"],
        "arrondissement": zone["Borough"],
    }
