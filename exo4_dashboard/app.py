"""Exercice 4 : tableau de bord Streamlit connecte au Data Warehouse.

Lancement depuis ``exo4_dashboard`` : ``uv run streamlit run app.py``.
"""
import plotly.express as px
import streamlit as st

import requetes

st.set_page_config(
    page_title="NYC Yellow Taxi - Dashboard", page_icon="🚕", layout="wide"
)

COULEUR = "#F2B705"
PALETTE = px.colors.qualitative.Safe


def nombre(valeur, decimales=0):
    """Formate un nombre a la francaise (espace pour les milliers).

    Parameters
    ----------
    valeur : float
        Nombre a formater.
    decimales : int
        Nombre de decimales. (Default value = 0)

    Returns
    -------
    str
        Nombre formate, ou un tiret si la valeur est absente.

    """
    if valeur is None or valeur != valeur:
        return "-"
    texte = f"{float(valeur):,.{decimales}f}"
    return texte.replace(",", " ").replace(".", ",")


@st.cache_resource
def connexion():
    """Cree une seule connexion pour toute la session Streamlit.

    Returns
    -------
    sqlalchemy.engine.Engine
        Moteur de connexion PostgreSQL.

    """
    return requetes.creer_engine()


@st.cache_data(ttl=600, show_spinner=False)
def bornes():
    """Periode couverte et arrondissements, mis en cache 10 minutes.

    Returns
    -------
    tuple
        Date min, date max et liste des arrondissements.

    """
    return requetes.bornes_et_arrondissements(connexion())


@st.cache_data(ttl=600, show_spinner="Requete PostgreSQL en cours...")
def charger(nom, debut, fin, statuts, arrondissements, **options):
    """Execute une requete de :mod:`requetes` et met le resultat en cache.

    Parameters
    ----------
    nom : str
        Nom de la fonction de :mod:`requetes` a appeler.
    debut : datetime.date
        Premier jour de la periode.
    fin : datetime.date
        Dernier jour de la periode.
    statuts : tuple of str
        Statuts qualite retenus.
    arrondissements : tuple of str
        Arrondissements de depart retenus ; vide pour tous.
    **options : dict
        Parametres supplementaires de la requete (limite, sens...).

    Returns
    -------
    pandas.DataFrame
        Resultat de la requete.

    """
    filtre = requetes.construire_filtre(debut, fin, statuts, arrondissements)
    return getattr(requetes, nom)(connexion(), filtre, **options)


def barres_horizontales(df, x, y, titre, couleur=None):
    """Diagramme en barres horizontales trie, la plus grande en haut.

    Parameters
    ----------
    df : pandas.DataFrame
        Donnees a afficher.
    x : str
        Colonne des valeurs.
    y : str
        Colonne des libelles.
    titre : str
        Titre du graphique.
    couleur : str
        Colonne de couleur optionnelle. (Default value = None)

    Returns
    -------
    plotly.graph_objects.Figure
        Graphique pret a afficher.

    """
    fig = px.bar(
        df.sort_values(x), x=x, y=y, orientation="h", title=titre,
        color=couleur, color_discrete_sequence=PALETTE if couleur else [
            COULEUR],
    )
    fig.update_layout(xaxis_title=None, yaxis_title=None,
                      legend_title=None)
    return fig


# ---------------------------------------------------------------- connexion
try:
    date_min, date_max, liste_arrondissements = bornes()
except Exception as erreur:
    st.error(
        "Connexion a PostgreSQL impossible. Verifier que le conteneur tourne "
        "(`docker compose up -d postgres`) et que le fichier `.env` a la "
        "racine du projet contient le bon mot de passe."
    )
    st.exception(erreur)
    st.stop()

if date_min is None:
    st.warning(
        "La table `dw.fact_trip` est vide : lancer d'abord les scripts SQL "
        "de l'exercice 3 puis `UnifiedPipeline` (exercice 2)."
    )
    st.stop()

# ------------------------------------------------------------------ filtres
with st.sidebar:
    st.header("Filtres")
    periode = st.date_input(
        "Periode de prise en charge",
        value=(date_min, date_max), min_value=date_min, max_value=date_max,
    )
    statuts = st.multiselect(
        "Statut qualite", requetes.STATUTS_QUALITE,
        default=list(requetes.STATUTS_QUALITE),
        help="VALIDE : aucune alerte. A_VERIFIER : course conservee mais "
             "avec au moins une alerte non bloquante (exercice 2).",
    )
    arrondissements = st.multiselect(
        "Arrondissement de depart", liste_arrondissements,
        placeholder="Tous les arrondissements",
    )
    st.divider()
    if st.button("Rafraichir les donnees"):
        st.cache_data.clear()
        st.rerun()
    st.caption("Source : Data Warehouse PostgreSQL `nyc_dw`, schema `dw`.")

if not isinstance(periode, tuple) or len(periode) != 2:
    st.info("Choisir une date de fin dans le calendrier.")
    st.stop()
if not statuts:
    st.info("Selectionner au moins un statut qualite.")
    st.stop()

FILTRE = (periode[0], periode[1], tuple(statuts), tuple(arrondissements))

# -------------------------------------------------------------------- titre
st.title("🚕 NYC Yellow Taxi - Tableau de bord")
st.caption(
    f"Courses prises en charge du {periode[0]:%d/%m/%Y} au "
    f"{periode[1]:%d/%m/%Y} - "
    + (", ".join(arrondissements) if arrondissements
       else "tous les arrondissements")
)

# --------------------------------------------------------------------- KPIs
k = charger("kpis", *FILTRE).iloc[0]
if not k["courses"]:
    st.warning("Aucune course ne correspond aux filtres.")
    st.stop()

colonnes = st.columns(6)
colonnes[0].metric("Courses", nombre(k["courses"]))
colonnes[1].metric(
    "Chiffre d'affaires",
    nombre(float(k["chiffre_affaires"]) / 1e6, 2) + " M$",
    help=nombre(k["chiffre_affaires"], 2) + " $",
)
colonnes[2].metric("Prix moyen", nombre(k["prix_moyen"], 2) + " $")
AIDE_PLAUSIBLE = ("Courses de 0,1 a 100 miles, de 1 min a 4 h et a moins de "
                  "80 mph : les valeurs aberrantes du fichier NYC sont "
                  "exclues de ce calcul.")
colonnes[3].metric("Distance moyenne", nombre(k["distance_moyenne"], 2)
                   + " mi", help=AIDE_PLAUSIBLE)
colonnes[4].metric("Duree moyenne", nombre(k["duree_moyenne_min"], 1)
                   + " min", help=AIDE_PLAUSIBLE)
colonnes[5].metric(
    "Pourboire (carte)",
    nombre(100 * (k["taux_pourboire_carte"] or 0), 1) + " %",
    help="Somme des pourboires / somme des tarifs, paiements par carte "
         "seulement : les pourboires en especes ne sont pas enregistres.",
)

temps, geo, paiements, qualite = st.tabs([
    "📈 Evolution temporelle", "🗺️ Geographie",
    "💳 Paiements et tarifs", "✅ Qualite des donnees",
])

# ------------------------------------------------------------------- temps
with temps:
    jours = charger("courses_par_jour", *FILTRE)
    jours["type"] = jours["week_end"].map({True: "Week-end",
                                           False: "Semaine"})
    fig = px.bar(
        jours, x="jour", y="courses", color="type",
        title="Courses par jour", color_discrete_map={
            "Semaine": COULEUR, "Week-end": "#5B6770"},
    )
    fig.update_layout(xaxis_title=None, yaxis_title="Courses",
                      legend_title=None)
    st.plotly_chart(fig, width="stretch")

    gauche, droite = st.columns(2)
    chaleur = charger("heatmap_jour_heure", *FILTRE)
    grille = (chaleur.pivot(index="jour_semaine", columns="heure",
                            values="courses")
              .reindex(index=range(1, 8), columns=range(24))
              .fillna(0))
    grille.index = [requetes.JOURS_SEMAINE[j] for j in grille.index]
    fig = px.imshow(
        grille, aspect="auto", color_continuous_scale="YlOrBr",
        labels={"x": "Heure de depart", "y": "", "color": "Courses"},
        title="Affluence par jour et heure",
    )
    gauche.plotly_chart(fig, width="stretch")

    heures = charger("par_heure", *FILTRE).rename(columns={
        "prix_moyen": "Prix moyen ($)", "vitesse_mph": "Vitesse (mph)"})
    fig = px.line(
        heures, x="heure", y=["Prix moyen ($)", "Vitesse (mph)"],
        markers=True,
        title="Prix moyen ($) et vitesse moyenne (mph) par heure",
        color_discrete_sequence=[COULEUR, "#5B6770"],
    )
    fig.update_layout(xaxis_title="Heure de depart", yaxis_title=None,
                      legend_title=None)
    droite.plotly_chart(fig, width="stretch")

# --------------------------------------------------------------------- geo
with geo:
    gauche, droite = st.columns(2)
    arr = charger("par_arrondissement", *FILTRE)
    gauche.plotly_chart(barres_horizontales(
        arr, "courses", "arrondissement",
        "Courses par arrondissement de depart"), width="stretch")
    fig = px.scatter(
        arr, x="distance_moyenne", y="prix_moyen", size="courses",
        text="arrondissement", title="Prix moyen et distance moyenne",
        color_discrete_sequence=[COULEUR], size_max=50,
        labels={"distance_moyenne": "Distance moyenne (mi)",
                "prix_moyen": "Prix moyen ($)"},
    )
    fig.update_traces(textposition="top center")
    droite.plotly_chart(fig, width="stretch")

    gauche, droite = st.columns(2)
    depart = charger("top_zones", *FILTRE, sens="depart", limite=10)
    gauche.plotly_chart(barres_horizontales(
        depart, "courses", "zone", "Top 10 des zones de depart",
        "arrondissement"), width="stretch")
    arrivee = charger("top_zones", *FILTRE, sens="arrivee", limite=10)
    droite.plotly_chart(barres_horizontales(
        arrivee, "courses", "zone", "Top 10 des zones d'arrivee",
        "arrondissement"), width="stretch")

    st.subheader("Trajets les plus frequents")
    trajets = charger("top_trajets", *FILTRE, limite=15)
    st.dataframe(
        trajets, hide_index=True, width="stretch",
        column_config={
            "depart": "Depart", "arrivee": "Arrivee",
            "courses": st.column_config.NumberColumn("Courses",
                                                     format="%d"),
            "prix_moyen": st.column_config.NumberColumn("Prix moyen",
                                                        format="%.2f $"),
            "distance_moyenne": st.column_config.NumberColumn(
                "Distance moyenne", format="%.2f mi"),
        },
    )

# --------------------------------------------------------------- paiements
with paiements:
    gauche, droite = st.columns(2)
    pay = charger("par_paiement", *FILTRE)
    fig = px.pie(pay, names="paiement", values="courses", hole=0.45,
                 title="Repartition des moyens de paiement",
                 color_discrete_sequence=PALETTE)
    gauche.plotly_chart(fig, width="stretch")
    fig = barres_horizontales(pay, "pourboire_moyen", "paiement",
                              "Pourboire moyen par course ($)")
    droite.plotly_chart(fig, width="stretch")

    gauche, droite = st.columns(2)
    tarifs = charger("par_tarif", *FILTRE)
    gauche.plotly_chart(barres_horizontales(
        tarifs, "prix_moyen", "tarif", "Prix moyen par code tarifaire ($)"),
        width="stretch")
    histo = charger("distribution_prix", *FILTRE, pas=5, plafond=100)
    histo["tranche"] = [
        "100 $ et +" if c >= 100 else f"{int(c)}-{int(c) + 5} $"
        for c in histo["classe"]
    ]
    fig = px.bar(histo, x="tranche", y="courses",
                 title="Distribution du montant paye",
                 color_discrete_sequence=[COULEUR])
    fig.update_layout(xaxis_title=None, yaxis_title="Courses")
    droite.plotly_chart(fig, width="stretch")

# ----------------------------------------------------------------- qualite
with qualite:
    st.markdown(
        "Les courses **rejetees** par l'exercice 2 sont en quarantaine dans "
        "RustFS et ne sont pas chargees dans le Data Warehouse. Les courses "
        "**A_VERIFIER** sont conservees avec leurs alertes."
    )
    gauche, droite = st.columns(2)
    statut = charger("qualite", *FILTRE)
    fig = px.pie(statut, names="statut", values="courses", hole=0.45,
                 title="Courses par statut qualite",
                 color="statut", color_discrete_map={
                     "VALIDE": "#2E8B57", "A_VERIFIER": COULEUR})
    gauche.plotly_chart(fig, width="stretch")
    alertes = charger("alertes", *FILTRE)
    if alertes.empty:
        droite.info("Aucune alerte sur la selection.")
    else:
        droite.plotly_chart(barres_horizontales(
            alertes, "courses", "alerte",
            "Courses concernees par alerte"), width="stretch")
