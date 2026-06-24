# Projet Big Data - Analyse de données de vente avec Spark et HDFS

## Présentation du projet

Ce projet a été réalisé dans le cadre du module Big Data.
L’objectif était de développer une solution d’analyse de données de vente en utilisant Apache Spark, PySpark et Hadoop HDFS.

Le dataset utilisé est le **Online Retail Dataset**, qui contient l’historique de transactions d’un site de vente en ligne.
Il contient environ 540 000 lignes avec des informations comme le numéro de facture, le produit, la quantité vendue, la date de vente, le prix unitaire, le client et le pays.

L’objectif principal du projet est de charger ces données, les nettoyer, les transformer, calculer des indicateurs commerciaux et proposer des analyses exploitables.

En complément du minimum demandé, j’ai également ajouté :

* un dashboard interactif avec Streamlit ;
* une segmentation client RFM ;
* une extension de traitement temps réel simulé avec Spark Structured Streaming.

---

## Technologies utilisées

Les principales technologies utilisées sont :

* Docker
* Apache Spark
* PySpark
* Hadoop HDFS
* Spark Structured Streaming
* Streamlit
* Python
* Pandas
* Plotly

Docker permet de lancer facilement l’environnement complet avec Spark, Hadoop et Streamlit sans installation locale complexe de Spark ou Hadoop.

---

## Architecture du projet

```text
projet_big_data_retail/
│
├── docker-compose.yml
│
├── app/
│   ├── analyse_retail.py
│   ├── analyse_streaming.py
│   ├── stream_producer.py
│   ├── dashboard.py
│   ├── convert_xlsx_to_csv.py
│   ├── Dockerfile.streamlit
│   └── requirements_dashboard.txt
│
├── data/
│   ├── raw/
│   │   └── Online Retail.xlsx
│   ├── processed/
│   │   └── online_retail.csv
│   ├── outputs/
│   │   ├── kpi/
│   │   ├── top_products_quantity/
│   │   ├── top_products_revenue/
│   │   ├── sales_by_country/
│   │   ├── monthly_sales/
│   │   ├── returns_analysis/
│   │   ├── rfm_segmented/
│   │   └── segment_summary/
│   └── stream/
│       ├── input/
│       ├── output/
│       └── checkpoint/
```

---

## Lancement de l’environnement Docker

Pour lancer les conteneurs Spark, Hadoop et Streamlit :

```bash
docker compose up -d
```

Pour vérifier que les conteneurs sont bien lancés :

```bash
docker ps
```

Les conteneurs principaux sont :

* `namenode` : gestion du système HDFS ;
* `datanode` : stockage des données HDFS ;
* `spark-master` : master Spark ;
* `spark-worker` : worker Spark ;
* `streamlit-dashboard` : application de visualisation.

Les interfaces web disponibles sont :

```text
HDFS NameNode : http://localhost:9870
Spark Master  : http://localhost:8080
Streamlit     : http://localhost:8501
```

---

## Préparation des données

Le dataset est initialement disponible au format Excel.
Un script permet de convertir le fichier Excel en CSV afin de faciliter son traitement avec Spark.

Le fichier Excel doit être placé dans :

```text
data/raw/Online Retail.xlsx
```

Puis la conversion peut être lancée avec :

```bash
python app/convert_xlsx_to_csv.py
```

Le fichier CSV généré est ensuite disponible dans :

```text
data/processed/online_retail.csv
```

---

## Stockage du dataset dans HDFS

Le fichier CSV est ensuite stocké dans HDFS.

Depuis le conteneur `namenode` :

```bash
hdfs dfs -mkdir -p /data/retail
hdfs dfs -put -f /tmp/online_retail.csv /data/retail/
hdfs dfs -ls /data/retail
```

Le fichier est ensuite disponible dans HDFS à l’emplacement suivant :

```text
/data/retail/online_retail.csv
```

Cette étape permet de répondre à la partie HDFS du projet.

---

## Application batch PySpark

Le script principal d’analyse est :

```text
app/analyse_retail.py
```

Il permet de :

* charger les données depuis HDFS ;
* afficher le schéma initial ;
* nettoyer les données ;
* supprimer les transactions non valides ;
* identifier les retours et annulations ;
* créer une colonne de chiffre d’affaires ;
* calculer plusieurs indicateurs commerciaux ;
* exporter les résultats au format CSV.

Pour lancer l’analyse :

```bash
docker exec -it spark-master bash
```

Puis dans le conteneur :

```bash
/spark/bin/spark-submit --master spark://spark-master:7077 /app/analyse_retail.py
```

---

## Nettoyage et transformation des données

Les principales transformations réalisées sont :

* conversion de la date de facture en timestamp ;
* conversion des quantités en entier ;
* conversion du prix unitaire en nombre décimal ;
* calcul de la colonne `TotalPrice` :

```text
TotalPrice = Quantity × UnitPrice
```

Les données conservées pour l’analyse commerciale sont les transactions valides avec :

* une facture non nulle ;
* un produit renseigné ;
* une description renseignée ;
* une quantité strictement positive ;
* un prix unitaire strictement positif ;
* une facture qui ne correspond pas à une annulation.

Les factures commençant par `C` ou les quantités négatives sont traitées séparément comme des retours ou annulations.

---

## Indicateurs calculés

L’application calcule plusieurs indicateurs :

* chiffre d’affaires total ;
* nombre total de commandes ;
* nombre de clients uniques ;
* nombre de produits uniques ;
* panier moyen ;
* montant estimé des retours ;
* nombre de factures annulées.

Ces indicateurs permettent d’avoir une première vision globale de l’activité commerciale.

---

## Analyses réalisées

Plusieurs analyses sont réalisées avec Spark :

### Analyse des produits

Deux classements sont produits :

* les produits les plus vendus en quantité ;
* les produits générant le plus de chiffre d’affaires.

Cela permet d’identifier les produits les plus importants pour l’activité.

### Analyse par pays

L’analyse par pays permet de comparer :

* le chiffre d’affaires par pays ;
* le nombre de commandes par pays ;
* le nombre de clients par pays.

Cette analyse montre la répartition géographique des ventes.

### Analyse temporelle

Les ventes sont regroupées par mois afin d’observer l’évolution du chiffre d’affaires dans le temps.

Cette analyse permet d’identifier les périodes les plus performantes.

### Analyse des retours et annulations

Les transactions annulées ou négatives sont analysées séparément afin d’estimer leur impact sur l’activité.

### Segmentation client RFM

Une segmentation RFM a été ajoutée afin d’analyser le comportement client.

Les trois dimensions utilisées sont :

* `Récence` : nombre de jours depuis le dernier achat ;
* `Fréquence` : nombre de commandes passées ;
* `Montant` : chiffre d’affaires généré par le client.

Les clients sont ensuite classés en plusieurs segments :

* meilleurs clients ;
* clients fidèles ;
* clients à réactiver ;
* clients standards.

Cette partie permet d’aller au-delà d’une simple analyse descriptive des ventes.

---

## Export des résultats

Les résultats sont exportés dans le dossier :

```text
data/outputs/
```

Les exports générés sont :

```text
kpi
top_products_quantity
top_products_revenue
sales_by_country
monthly_sales
returns_analysis
rfm_segmented
segment_summary
```

Ces fichiers sont ensuite utilisés par le dashboard Streamlit.

---

## Dashboard Streamlit

Une application Streamlit a été développée afin de rendre les résultats plus lisibles et interactifs.

Le fichier principal est :

```text
app/dashboard.py
```

Le dashboard est disponible à l’adresse :

```text
http://localhost:8501
```

Il contient plusieurs pages :

* Vue d’ensemble ;
* Produits ;
* Pays ;
* Evolution temporelle ;
* Clients RFM ;
* Retours et annulations ;
* Temps réel.

Le dashboard permet de visualiser les indicateurs sous forme de tableaux, graphiques interactifs et KPI.

---

## Extension temps réel

Une extension de traitement temps réel simulé a été ajoutée.

L’idée est de simuler l’arrivée progressive de transactions comme dans un vrai système e-commerce.

Deux scripts sont utilisés :

```text
app/stream_producer.py
app/analyse_streaming.py
```

Le fichier `stream_producer.py` envoie progressivement des petits lots de transactions dans le dossier :

```text
data/stream/input/
```

Le fichier `analyse_streaming.py` utilise Spark Structured Streaming pour surveiller ce dossier et traiter automatiquement les nouveaux fichiers.

Les résultats du streaming sont exportés dans :

```text
data/stream/output/
```

Les fichiers générés sont :

```text
live_metrics.csv
live_country_sales.csv
live_top_products.csv
seen_orders.txt
seen_customers.txt
```

---

## Lancement du streaming

Dans un premier terminal, lancer Spark Streaming :

```bash
docker exec -it spark-master bash
```

Puis :

```bash
/spark/bin/spark-submit --master spark://spark-master:7077 /app/analyse_streaming.py
```

Dans un deuxième terminal, lancer le producteur de données :

```bash
docker exec -it streamlit-dashboard python /app/stream_producer.py
```

Le producteur envoie progressivement les transactions, et Spark les traite automatiquement par micro-batch.

La page `Temps réel` du dashboard Streamlit permet ensuite de visualiser :

* le chiffre d’affaires cumulé en streaming ;
* le nombre de lignes traitées ;
* le nombre de commandes cumulées ;
* le nombre de clients cumulés ;
* le chiffre d’affaires par batch ;
* le top pays en streaming ;
* le top produits en streaming.

---

## Résultats obtenus

Le projet permet d’obtenir une vision complète de l’activité commerciale :

* les performances globales ;
* les meilleurs produits ;
* les pays les plus importants ;
* l’évolution du chiffre d’affaires ;
* le poids des retours et annulations ;
* les segments clients ;
* les indicateurs mis à jour en temps réel simulé.

Le dashboard permet de rendre ces résultats facilement exploitables par un utilisateur non technique.

---

## Difficultés rencontrées

Plusieurs difficultés techniques ont été rencontrées pendant le projet :

* configuration de Docker avec WSL 2 ;
* mise en place du cluster HDFS ;
* lecture des fichiers depuis HDFS avec Spark ;
* export des résultats Spark dans un format compatible avec Pandas et Streamlit ;
* gestion des descriptions produits contenant des virgules dans les fichiers CSV ;
* mise en place du streaming sans dépendance Pandas dans le conteneur Spark.

Ces problèmes ont été corrigés progressivement afin d’obtenir une solution fonctionnelle.

---

## Conclusion

Ce projet m’a permis de mettre en pratique plusieurs notions importantes du Big Data :

* le stockage distribué avec HDFS ;
* le traitement distribué avec Spark ;
* le développement d’une application PySpark ;
* le nettoyage et la transformation de données ;
* le calcul d’indicateurs commerciaux ;
* la visualisation de résultats avec Streamlit ;
* le traitement de données en temps réel simulé avec Spark Structured Streaming.

La solution développée répond au minimum demandé dans le sujet, tout en ajoutant plusieurs améliorations comme le dashboard interactif, la segmentation client RFM et l’extension temps réel.
