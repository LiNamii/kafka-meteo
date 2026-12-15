# Kafka Météo — flux temps réel et climatologie

Projet de TP autour de Kafka, Spark Structured Streaming et HDFS. Il collecte des observations météo avec Open-Meteo, calcule des alertes en temps réel, archive les données et expose les résultats dans un tableau de bord web.

## Aperçu

Le dépôt couvre les exercices 1 à 13 du sujet :

| Partie | Réalisation |
| --- | --- |
| Kafka | Création de `weather_stream`, message de démonstration et consommateur configurable |
| Météo temps réel | Producteur Open-Meteo par coordonnées ou par ville et pays |
| Traitement Spark | Ajout des horodatages et des niveaux d’alerte vent/chaleur |
| Agrégats | Fenêtres de 5 minutes glissantes chaque minute, statistiques de température et comptage des alertes |
| HDFS | Journaux d’alertes organisés par pays et ville |
| Visualisations | Courbes de température et de vent, alertes par niveau et code météo dominant par pays |
| Historique | Import d’environ dix ans de données, records climatiques et profils mensuels enrichis |
| Anomalies | Comparaison du flux avec les profils historiques, publication Kafka et archivage HDFS |
| Frontend | Tableau de bord regroupant mesures, historique, climatologie, records et anomalies |

## Architecture

```text
Open-Meteo ──> Kafka: weather_stream ──> Spark ──> weather_transformed
                                                ├──> weather_aggregates
                                                ├──> HDFS: alertes ──> graphiques PNG
                                                └──> profils HDFS ──> weather_anomalies
                                                                        │
Historique Open-Meteo ──> weather_history_raw + HDFS ──> records/profils ──┴──> frontend
```

Les scripts sont dans [`work/kafka_tp`](work/kafka_tp/). Docker Compose fournit Kafka, Spark, JupyterLab et HDFS. Les scripts sont prévus pour s’exécuter dans le conteneur `pyspark_notebook`, où Kafka est accessible à `kafka:9092`. Depuis l’hôte, le broker est exposé sur `localhost:9094`.

## Démarrage

Prérequis : Docker Desktop avec Docker Compose et Python pour servir les fichiers statiques du tableau de bord.

```powershell
docker compose up -d --build
python -m http.server 8766 --bind 127.0.0.1 --directory frontend
```

Ouvrir les interfaces :

| Service | Adresse |
| --- | --- |
| Tableau de bord | [http://localhost:8766](http://localhost:8766) |
| Spark Master | [http://localhost:8080](http://localhost:8080) |
| HDFS NameNode | [http://localhost:9870](http://localhost:9870) |
| JupyterLab | [http://localhost:8888](http://localhost:8888) — jeton visible dans les logs du conteneur |

Ouvrir un terminal dans le conteneur notebook :

```powershell
docker exec -it pyspark_notebook bash
cd /home/jovyan/work/kafka_tp
```

Les commandes ci-dessous sont à lancer dans ce terminal. Pour arrêter l’infrastructure : `docker compose down` depuis le dossier du dépôt.

## Parcours des exercices

### 1–3 et 6 — topics, consommateur et producteur météo

```bash
python create_topic.py
python consume.py weather_stream --from-beginning
python current_weather.py Paris --country France --interval 60
```

Le producteur accepte également `--latitude` et `--longitude` à la place du nom de ville. Chaque observation inclut la ville, le pays, les coordonnées et l’heure de l’événement. Le producteur utilise la clé Kafka `pays/ville`.

### 4–5 — transformation et agrégats en streaming

Dans des terminaux distincts, démarrer d’abord les traitements, puis le producteur :

```bash
spark-submit spark_weather.py
spark-submit spark_aggregates.py
```

`spark_weather.py` lit `weather_stream`, ajoute `event_time`, `temperature`, `windspeed`, `wind_alert_level` et `heat_alert_level`, puis publie dans `weather_transformed`. Les seuils suivent le sujet : vent `< 10`, `10–20`, `> 20 m/s` et température `< 25`, `25–35`, `> 35 °C`.

`spark_aggregates.py` calcule, par ville et pays, les moyennes, minimums et maximums de température ainsi que les nombres d’alertes de vent et de chaleur sur des fenêtres de 5 minutes glissant chaque minute. Les résultats vont dans `weather_aggregates`.

### 7–8 — archivage HDFS et graphiques

```bash
spark-submit hdfs_alerts.py
spark-submit weather_dashboard.py --city Paris --country France
```

Le consommateur streaming écrit les messages de `weather_transformed` dans `/hdfs-data/{country}/{city}/alerts.json`. Le job batch lit ces journaux et génère les graphiques dans `frontend/`.

### 9–12 — historique, records et profils saisonniers

```bash
python current_weather_archive.py Paris --country France
spark-submit spark_history.py --mode all
```

L’import récupère environ dix ans de données quotidiennes, publie les lignes brutes dans `weather_history_raw` et les archive dans HDFS. Le traitement batch publie les records dans `weather_records`, calcule les records de température, de rafale et de précipitations sur sept jours, puis construit les profils mensuels : moyenne, dispersion, min/max, médiane, quantiles, mois manquants et indicateur de validité.

Les exports utilisés par le tableau de bord sont `frontend/history_data.json`, `frontend/seasonal_profile.json` et `frontend/climate_records.json`.

### 13 — anomalies et tableau de bord global

Après la création des profils, démarrer le traitement d’anomalies :

```bash
spark-submit spark_anomalies.py
```

Le job compare chaque mesure à son profil mensuel : écart de température supérieur à 5 °C, vent dépassant la moyenne historique de deux écarts-types, ou fréquence d’alerte jugée incohérente. Il publie les anomalies dans `weather_anomalies`, les archive sous `/hdfs-data/{country}/{city}/anomalies/{year}/{month}/` et met à jour `frontend/anomalies.json`.

Le tableau de bord global est servi par le serveur HTTP lancé au démarrage. Il rassemble le flux récent, l’historique, les profils saisonniers, les records et les anomalies.

## Fichiers principaux

- [`docker-compose.yml`](docker-compose.yml) — services et ports de l’infrastructure.
- [`docker/Dockerfile`](docker/Dockerfile) — image Spark avec dépendances Kafka et connecteur Spark-Kafka.
- [`work/kafka_tp/`](work/kafka_tp/) — producteurs, consommateurs et traitements Spark.
- [`frontend/index.html`](frontend/index.html) — interface du tableau de bord.
- [`TP_KAFKA (1).pdf`](<TP_KAFKA (1).pdf>) — sujet du TP.

## Notes de lecture du sujet

- La probabilité mensuelle d’alerte est calculée à partir d’un critère combiné (chaleur **ou** vent). Le sujet peut être interprété comme demandant une probabilité séparée pour chaque type d’alerte ; ce choix est à expliquer ou à séparer si le professeur attend deux probabilités distinctes.
- Le profil saisonnier conserve les valeurs et renseigne `is_valid` et `month_missing` ; les valeurs hors bornes ne sont pas supprimées. Cela permet de rendre la validation visible dans le tableau de bord.
- Les sorties, les seuils et les chemins présents dans les scripts correspondent aux étapes décrites dans le sujet. L’exécution de bout en bout n’a pas été vérifiée dans cette revue.
