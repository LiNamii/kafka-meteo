# TP Kafka - meteo

Scripts d'execution prevus dans `pyspark-notebook`, sous `/home/jovyan/work/kafka_tp`. Kafka est accessible a `kafka:9092` depuis les conteneurs et a `localhost:9094` depuis l'hote. HDFS est monte sous `/hdfs-data` et accessible par WebHDFS sur `http://namenode:9870`.

## Demarrage

```powershell
docker compose up -d --build
python -m http.server 8766 --bind 127.0.0.1 --directory frontend
```

Interfaces : dashboard `http://localhost:8766/`, Spark Master `http://localhost:8080`, HDFS `http://localhost:9870`, JupyterLab `http://localhost:8888` (jeton affiche dans les logs du conteneur).

## Exercices 1-3 et 6 - producteur/consommateur

Dans un terminal du notebook :

```bash
cd /home/jovyan/work/kafka_tp
python create_topic.py
python consume.py weather_stream --from-beginning
python current_weather.py Paris --country France --interval 60
```

Le producteur resout la ville par geocodage Open-Meteo et publie les observations reelles en JSON dans `weather_stream`; le consommateur permet de les lire. Depuis l'hote, utilisez `--bootstrap localhost:9094`.

## Exercices 4-5 - traitement et agregation

Lancer `spark_weather.py`, puis `spark_aggregates.py`. Le premier transforme le flux et publie les niveaux d'alerte dans `weather_transformed`. Les seuils sont vent `<10`, `10-20`, `>20` m/s et temperature `<25`, `25-35`, `>35` deg C. `spark_aggregates.py` calcule moyenne/min/max de temperature et nombres d'alertes sur fenetres de cinq minutes glissantes d'une minute, puis publie dans `weather_aggregates`.

## Exercices 7-8 - HDFS et visualisations

`hdfs_alerts.py` consomme le flux transforme, ecrit les alertes en JSON Lines dans HDFS et actualise les mesures du frontend. `weather_dashboard.py` lit ces journaux et genere quatre PNG : temperature, vent, alertes par niveau et code meteo dominant par pays. Execution :

```bash
spark-submit weather_dashboard.py --city Paris --country France
```

## Exercices 9-12 - historique, records et profils

```bash
python current_weather_archive.py Paris --country France
spark-submit spark_history.py --mode all
```

L'archive Open-Meteo contient dix ans de releves quotidiens et est publiee dans `weather_history_raw` et sous `/hdfs-data/{pays}/{ville}/weather_history_raw/`. Le batch calcule les jours les plus chauds/froids, la rafale maximale et la periode de sept jours la plus pluvieuse (`weather_records`). Il calcule ensuite les statistiques et quantiles mensuels, signale les mois absents et valide les valeurs, puis ecrit les profils enrichis dans HDFS. Les donnees du frontend sont exportees dans `frontend/history_data.json`, `frontend/seasonal_profile.json` et `frontend/climate_records.json`.

## Exercice 13 - anomalies et interface

Apres le calcul des profils, demarrer `spark_anomalies.py`. Le flux temps reel est compare aux references mensuelles; le job detecte les ecarts de temperature de plus de 5 deg C, le vent au-dela de moyenne + 2 ecarts-types et les alertes incompatibles avec leur frequence historique. Il publie vers `weather_anomalies`, ecrit les resultats dans HDFS et exporte `frontend/anomalies.json`.

Le dernier exercice 13 demande aussi une interface globale. `frontend/index.html` presente les mesures reelles, les courbes d'historique et saisonnieres, les quatre graphiques issus des journaux HDFS, les records et les anomalies. Elle n'invente pas de mesures si des fichiers reels manquent. Chaque flux Spark utilise son propre checkpoint HDFS pour reprendre les offsets et l'etat des fenetres.
