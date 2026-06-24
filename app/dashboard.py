from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st


# ============================================================
# Configuration générale
# ============================================================

st.set_page_config(
    page_title="Dashboard Big Data - Online Retail",
    page_icon="🛒",
    layout="wide"
)

BASE_DIR = Path("/data/outputs")
STREAM_DIR = Path("/data/stream/output")


# ============================================================
# Fonctions utilitaires
# ============================================================

@st.cache_data
def read_spark_csv(folder_name: str) -> pd.DataFrame:
    """
    Lit un résultat Spark exporté en CSV.
    Spark crée un dossier contenant un fichier part-00000...csv.
    """
    folder_path = BASE_DIR / folder_name

    if not folder_path.exists():
        return pd.DataFrame()

    csv_files = list(folder_path.glob("part-*.csv"))

    if not csv_files:
        return pd.DataFrame()

    return pd.read_csv(
        csv_files[0],
        sep=";",
        quotechar='"',
        engine="python"
    )

@st.cache_data(ttl=3)
def read_live_csv(file_name: str) -> pd.DataFrame:
    """
    Lit un fichier CSV produit par le streaming.
    Cache court pour permettre le rafraîchissement quasi temps réel.
    """
    file_path = STREAM_DIR / file_name

    if not file_path.exists():
        return pd.DataFrame()

    return pd.read_csv(
        file_path,
        sep=";",
        quotechar='"',
        engine="python"
    )


def safe_numeric(series):
    return pd.to_numeric(series, errors="coerce")


def display_missing_data_message(name: str):
    st.warning(
        f"Les données `{name}` sont introuvables. "
        "Relance d'abord le script PySpark `analyse_retail.py`."
    )


# ============================================================
# Chargement des données
# ============================================================

kpi_df = read_spark_csv("kpi")
top_quantity_df = read_spark_csv("top_products_quantity")
top_revenue_df = read_spark_csv("top_products_revenue")
country_df = read_spark_csv("sales_by_country")
monthly_df = read_spark_csv("monthly_sales")
returns_df = read_spark_csv("returns_analysis")
rfm_df = read_spark_csv("rfm_segmented")
segment_df = read_spark_csv("segment_summary")
live_metrics_df = read_live_csv("live_metrics.csv")
live_country_df = read_live_csv("live_country_sales.csv")
live_products_df = read_live_csv("live_top_products.csv")


# ============================================================
# Titre
# ============================================================

st.title("🛒 Dashboard Big Data - Online Retail")
st.markdown(
    """
    Cette application présente les résultats de l'analyse du dataset **Online Retail**.
    Les données sont traitées avec **Apache Spark / PySpark**, stockées dans **HDFS**,
    puis visualisées dans ce dashboard **Streamlit**.
    """
)


# ============================================================
# Sidebar
# ============================================================

st.sidebar.title("Navigation")

page = st.sidebar.radio(
    "Choisir une analyse",
    ["Vue d'ensemble",
    "Produits",
    "Pays",
    "Evolution temporelle",
    "Clients RFM",
    "Retours et annulations",
    "Temps réel"]
)

st.sidebar.markdown("---")
st.sidebar.info(
    "Projet Big Data : Spark, HDFS, PySpark et Streamlit."
)


# ============================================================
# Page 1 : Vue d'ensemble
# ============================================================

if page == "Vue d'ensemble":
    st.header("Vue d'ensemble des ventes")

    if kpi_df.empty:
        display_missing_data_message("kpi")
    else:
        kpi_dict = dict(zip(kpi_df["Indicateur"], kpi_df["Valeur"]))

        col1, col2, col3, col4, col5 = st.columns(5)

        ca_total = float(kpi_dict.get("Chiffre d'affaires total", 0))
        nb_commandes = int(float(kpi_dict.get("Nombre de commandes", 0)))
        nb_clients = int(float(kpi_dict.get("Nombre de clients uniques", 0)))
        nb_produits = int(float(kpi_dict.get("Nombre de produits uniques", 0)))
        panier_moyen = float(kpi_dict.get("Panier moyen", 0))

        col1.metric("CA total", f"{ca_total:,.2f} £")
        col2.metric("Commandes", f"{nb_commandes:,}")
        col3.metric("Clients", f"{nb_clients:,}")
        col4.metric("Produits", f"{nb_produits:,}")
        col5.metric("Panier moyen", f"{panier_moyen:,.2f} £")

        st.subheader("Tableau des indicateurs")
        st.dataframe(kpi_df, use_container_width=True)

    st.markdown("---")

    if not monthly_df.empty:
        monthly_df["ChiffreAffaires"] = safe_numeric(monthly_df["ChiffreAffaires"])

        fig = px.line(
            monthly_df,
            x="Mois",
            y="ChiffreAffaires",
            markers=True,
            title="Evolution mensuelle du chiffre d'affaires"
        )
        st.plotly_chart(fig, use_container_width=True)


# ============================================================
# Page 2 : Produits
# ============================================================

elif page == "Produits":
    st.header("Analyse des produits")

    col1, col2 = st.columns(2)

    with col1:
        st.subheader("Top produits par quantité vendue")

        if top_quantity_df.empty:
            display_missing_data_message("top_products_quantity")
        else:
            top_quantity_df["QuantiteVendue"] = safe_numeric(top_quantity_df["QuantiteVendue"])

            fig = px.bar(
                top_quantity_df.head(10).sort_values("QuantiteVendue"),
                x="QuantiteVendue",
                y="Description",
                orientation="h",
                title="Top 10 produits les plus vendus"
            )
            st.plotly_chart(fig, use_container_width=True)
            st.dataframe(top_quantity_df.head(20), use_container_width=True)

    with col2:
        st.subheader("Top produits par chiffre d'affaires")

        if top_revenue_df.empty:
            display_missing_data_message("top_products_revenue")
        else:
            top_revenue_df["ChiffreAffaires"] = safe_numeric(top_revenue_df["ChiffreAffaires"])

            fig = px.bar(
                top_revenue_df.head(10).sort_values("ChiffreAffaires"),
                x="ChiffreAffaires",
                y="Description",
                orientation="h",
                title="Top 10 produits par chiffre d'affaires"
            )
            st.plotly_chart(fig, use_container_width=True)
            st.dataframe(top_revenue_df.head(20), use_container_width=True)


# ============================================================
# Page 3 : Pays
# ============================================================

elif page == "Pays":
    st.header("Analyse géographique")

    if country_df.empty:
        display_missing_data_message("sales_by_country")
    else:
        country_df["ChiffreAffaires"] = safe_numeric(country_df["ChiffreAffaires"])
        country_df["NombreCommandes"] = safe_numeric(country_df["NombreCommandes"])
        country_df["NombreClients"] = safe_numeric(country_df["NombreClients"])

        st.subheader("Chiffre d'affaires par pays")

        fig = px.bar(
            country_df.head(15).sort_values("ChiffreAffaires"),
            x="ChiffreAffaires",
            y="Country",
            orientation="h",
            title="Top 15 pays par chiffre d'affaires"
        )
        st.plotly_chart(fig, use_container_width=True)

        st.subheader("Détail des ventes par pays")
        st.dataframe(country_df, use_container_width=True)


# ============================================================
# Page 4 : Evolution temporelle
# ============================================================

elif page == "Evolution temporelle":
    st.header("Evolution temporelle des ventes")

    if monthly_df.empty:
        display_missing_data_message("monthly_sales")
    else:
        monthly_df["ChiffreAffaires"] = safe_numeric(monthly_df["ChiffreAffaires"])
        monthly_df["NombreCommandes"] = safe_numeric(monthly_df["NombreCommandes"])

        col1, col2 = st.columns(2)

        with col1:
            fig = px.line(
                monthly_df,
                x="Mois",
                y="ChiffreAffaires",
                markers=True,
                title="Chiffre d'affaires mensuel"
            )
            st.plotly_chart(fig, use_container_width=True)

        with col2:
            fig = px.line(
                monthly_df,
                x="Mois",
                y="NombreCommandes",
                markers=True,
                title="Nombre de commandes mensuel"
            )
            st.plotly_chart(fig, use_container_width=True)

        st.subheader("Données mensuelles")
        st.dataframe(monthly_df, use_container_width=True)


# ============================================================
# Page 5 : Clients RFM
# ============================================================

elif page == "Clients RFM":
    st.header("Segmentation client RFM")

    if segment_df.empty:
        display_missing_data_message("segment_summary")
    else:
        segment_df["NombreClients"] = safe_numeric(segment_df["NombreClients"])
        segment_df["MontantMoyen"] = safe_numeric(segment_df["MontantMoyen"])
        segment_df["FrequenceMoyenne"] = safe_numeric(segment_df["FrequenceMoyenne"])
        segment_df["RecenceMoyenne"] = safe_numeric(segment_df["RecenceMoyenne"])

        col1, col2 = st.columns(2)

        with col1:
            fig = px.pie(
                segment_df,
                names="SegmentClient",
                values="NombreClients",
                title="Répartition des segments clients"
            )
            st.plotly_chart(fig, use_container_width=True)

        with col2:
            fig = px.bar(
                segment_df.sort_values("MontantMoyen"),
                x="MontantMoyen",
                y="SegmentClient",
                orientation="h",
                title="Montant moyen par segment"
            )
            st.plotly_chart(fig, use_container_width=True)

        st.subheader("Synthèse des segments")
        st.dataframe(segment_df, use_container_width=True)

    st.markdown("---")

    if not rfm_df.empty:
        st.subheader("Top clients par montant")

        rfm_df["Montant"] = safe_numeric(rfm_df["Montant"])
        st.dataframe(
            rfm_df.sort_values("Montant", ascending=False).head(30),
            use_container_width=True
        )


# ============================================================
# Page 6 : Retours et annulations
# ============================================================

elif page == "Retours et annulations":
    st.header("Analyse des retours et annulations")

    if returns_df.empty:
        display_missing_data_message("returns_analysis")
    else:
        col1, col2, col3 = st.columns(3)

        row = returns_df.iloc[0]

        col1.metric(
            "Lignes de retour",
            f"{int(float(row['NombreLignesRetour'])):,}"
        )

        col2.metric(
            "Factures de retour",
            f"{int(float(row['NombreFacturesRetour'])):,}"
        )

        col3.metric(
            "Montant estimé",
            f"{float(row['MontantRetourEstime']):,.2f} £"
        )

        st.subheader("Détail")
        st.dataframe(returns_df, use_container_width=True)
# ============================================================
# Page 7 : Temps réel
# ============================================================

elif page == "Temps réel":
    st.header("Analyse temps réel simulée")

    st.markdown(
        """
        Cette page affiche les indicateurs produits par **Spark Structured Streaming**.
        Le flux est simulé par l'arrivée progressive de fichiers CSV dans un dossier surveillé par Spark.
        """
    )

    if st.button("Rafraîchir les données live"):
        st.cache_data.clear()
        st.rerun()

    if live_metrics_df.empty:
        st.warning(
            "Aucune donnée temps réel disponible. "
            "Lance d'abord `analyse_streaming.py`, puis `stream_producer.py`."
        )
    else:
        live_metrics_df["BatchRevenue"] = safe_numeric(live_metrics_df["BatchRevenue"])
        live_metrics_df["BatchRows"] = safe_numeric(live_metrics_df["BatchRows"])
        live_metrics_df["CumulativeRevenue"] = safe_numeric(live_metrics_df["CumulativeRevenue"])
        live_metrics_df["CumulativeRows"] = safe_numeric(live_metrics_df["CumulativeRows"])
        live_metrics_df["CumulativeOrders"] = safe_numeric(live_metrics_df["CumulativeOrders"])
        live_metrics_df["CumulativeCustomers"] = safe_numeric(live_metrics_df["CumulativeCustomers"])

        last_row = live_metrics_df.iloc[-1]

        col1, col2, col3, col4 = st.columns(4)

        col1.metric(
            "CA cumulé live",
            f"{float(last_row['CumulativeRevenue']):,.2f} £"
        )

        col2.metric(
            "Lignes traitées",
            f"{int(float(last_row['CumulativeRows'])):,}"
        )

        col3.metric(
            "Commandes cumulées",
            f"{int(float(last_row['CumulativeOrders'])):,}"
        )

        col4.metric(
            "Clients cumulés",
            f"{int(float(last_row['CumulativeCustomers'])):,}"
        )

        st.subheader("Evolution du chiffre d'affaires cumulé")

        fig = px.line(
            live_metrics_df,
            x="BatchId",
            y="CumulativeRevenue",
            markers=True,
            title="CA cumulé traité en streaming"
        )
        st.plotly_chart(fig, use_container_width=True)

        st.subheader("Chiffre d'affaires par micro-batch")

        fig = px.bar(
            live_metrics_df,
            x="BatchId",
            y="BatchRevenue",
            title="CA traité à chaque micro-batch"
        )
        st.plotly_chart(fig, use_container_width=True)

        st.subheader("Détail des micro-batches")
        st.dataframe(live_metrics_df, use_container_width=True)

    st.markdown("---")

    col1, col2 = st.columns(2)

    with col1:
        st.subheader("Top pays live")

        if live_country_df.empty:
            st.info("Aucune donnée pays live disponible.")
        else:
            live_country_df["Revenue"] = safe_numeric(live_country_df["Revenue"])

            fig = px.bar(
                live_country_df.head(10).sort_values("Revenue"),
                x="Revenue",
                y="Country",
                orientation="h",
                title="Top 10 pays en streaming"
            )
            st.plotly_chart(fig, use_container_width=True)
            st.dataframe(live_country_df.head(20), use_container_width=True)

    with col2:
        st.subheader("Top produits live")

        if live_products_df.empty:
            st.info("Aucune donnée produit live disponible.")
        else:
            live_products_df["Revenue"] = safe_numeric(live_products_df["Revenue"])

            fig = px.bar(
                live_products_df.head(10).sort_values("Revenue"),
                x="Revenue",
                y="Description",
                orientation="h",
                title="Top 10 produits en streaming"
            )
            st.plotly_chart(fig, use_container_width=True)
            st.dataframe(live_products_df.head(20), use_container_width=True)