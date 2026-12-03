# SahlPay — plateforme Big Data pour portefeuille mobile

Suivi des paiements en temps réel et détection de structures inhabituelles avec Apache Spark, Kafka, Delta Lake, GraphFrames et GraphX.

```
producer.py → Kafka (topic transactions, 3 partitions) → Spark Structured Streaming → MinIO (Bronze → Silver → Gold)
                                                                       └→ GraphFrames (PySpark) / GraphX (Scala) → gold/graph_analysis
```

## Versions

| Composant | Version | Remarque |
|---|---|---|
| Apache Spark | 3.5.1 (Scala 2.12.18, Java 17, Python 3.10) | image `apache/spark:3.5.1-scala2.12-java17-python3-ubuntu` |
| Kafka | 3.7.0, mode KRaft | image `apache/kafka:3.7.0` |
| Connecteur Kafka | `spark-sql-kafka-0-10_2.12:3.5.1` + `kafka-clients:3.4.1` | jars intégrés à l'image |
| S3A / MinIO | `hadoop-aws:3.3.4` + `aws-java-sdk-bundle:1.12.262` | `pgsty/minio:RELEASE.2026-08-04T00-00-00Z`, `pgsty/mc:RELEASE.2026-10-26T00-00-00Z` (fork communautaire : les images officielles `minio/minio` ne sont plus publiées) |
| Delta Lake | `delta-spark_2.12:3.2.0` (+ module Python `delta-spark==3.2.0`) | compatible Spark 3.5 |
| GraphFrames | `0.8.3-spark3.5-s_2.12` | module Python chargé depuis le jar (`PYTHONPATH`) |
| Jupyter | JupyterLab 4.2.5 | même image que le cluster (même Python driver/executors) |

Tous les jars sont téléchargés **à la construction de l'image** (`docker/spark/Dockerfile`) dans `/opt/spark/jars`, de sorte que driver, executors, `spark-submit` et `spark-shell` partagent exactement le même classpath (pas de `--packages` à l'exécution). Équivalent sans image personnalisée :

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.hadoop:hadoop-aws:3.3.4,io.delta:delta-spark_2.12:3.2.0,graphframes:graphframes:0.8.3-spark3.5-s_2.12 \
             --repositories https://repos.spark-packages.org ...
```

## Arborescence

```
docker-compose.yml           Kafka (KRaft), MinIO + mc, Spark Master, 2 Workers, History Server, Jupyter
docker/spark/                Dockerfile, spark-defaults.conf (S3A, Delta, event log), requirements.txt
producer/generate_merchants.py   référentiel data/merchants.json (300 lignes)
producer/producer.py         générateur de transactions (mode file / kafka), retards, doublons, scénarios de fraude
data/                        merchants.json, fraud_ground_truth.json (vérité terrain des scénarios)
src/common.py                session Spark, chemins du lac, schémas, enrichissement partagé
src/part1_cluster.py         Partie 1
src/part2_rdd.py             Partie 2 (RDD)
src/part3_sql.py             Partie 3 (DataFrame, SQL, UDF, Parquet, explain)
src/part4_streaming.py       Partie 4 (Structured Streaming, bronze, watermark)
src/part5_pipeline.py        Partie 5 (dédoublonnage, silver, fenêtres, Delta gold)
src/part5_verify.py          Partie 5 (relecture Delta, DESCRIBE HISTORY, offsets, preuve de reprise)
src/part6_graphframes.py     Partie 6 (GraphFrames : modèle, motifs, degrés, anomalies, visualisation)
graphx/GraphXAnalysis.scala  Partie 6 (GraphX en Scala : degrees, connectedComponents, pageRank)
src/part6_compare.py         Partie 6 (comparaison GraphFrames / GraphX)
src/dashboard.py             tableau de bord conformité HTML (outputs/dashboard_conformite.html)
notebooks/partie1_cluster.ipynb
rapport/rapport.md           rapport (à exporter en PDF)
outputs/                     sorties des scripts (JSON, explain, figures) — créées à l'exécution
```

## Démarrage

Prérequis : Docker Desktop (≈ 8 Go de RAM alloués), ports libres 7077, 8080-8082, 8888, 9000-9001, 9094, 18080, 4040-4045.

```bash
python producer/generate_merchants.py          # déjà fait : data/merchants.json est versionné
docker compose up -d --build                   # 1re fois : construction de l'image (~5 min)
docker compose ps                              # kafka-init doit être "exited (0)"
docker compose logs kafka-init mc              # topic transactions (3 partitions) + bucket lake
```

| Interface | URL |
|---|---|
| Spark Master (2 Workers actifs) | http://localhost:8080 |
| Spark UI de l'application en cours | http://localhost:4040 |
| Spark History Server (DAG après exécution) | http://localhost:18080 |
| Console MinIO (`minioadmin` / `minioadmin123`) | http://localhost:9001 |
| JupyterLab | http://localhost:8888 |

Toutes les commandes Spark s'exécutent dans le conteneur `jupyter` (répertoire de travail `/opt/project` = ce dépôt). Le master `spark://spark-master:7077` et la configuration S3A/Delta viennent de `spark-defaults.conf`.

### Partie 1 — cluster

```bash
docker compose exec jupyter spark-submit src/part1_cluster.py
```
ou le notebook `notebooks/partie1_cluster.ipynb`. Captures : Master UI (2 Workers ALIVE), console MinIO (bucket `lake`).

### Partie 2 — RDD

```bash
docker compose exec jupyter python3 producer/producer.py --mode file --n 50000
docker compose exec mc mc cp /data/transactions_history.jsonl local/lake/bronze/history/
docker compose exec jupyter spark-submit src/part2_rdd.py --hold 600
```
`--hold 600` garde l'application 10 min pour capturer le DAG sur http://localhost:4040 (sinon : History Server).

### Partie 3 — Spark SQL / DataFrames

```bash
docker compose exec jupyter spark-submit src/part3_sql.py --hold 600
```
Sorties : `outputs/part3_explain_join.txt`, `outputs/part3_timings.json`, Parquet `lake/silver/transactions_history/city=…`.

### Partie 4 — Structured Streaming

Deux terminaux :
```bash
docker compose exec jupyter python3 producer/producer.py --mode kafka --rate 20
docker compose exec jupyter spark-submit src/part4_streaming.py
```
Le producteur affiche les événements envoyés avec plus de 10 min de retard (`[LATE] …`, journal complet dans `data/producer_late_events.log`) ; le script Spark affiche le watermark courant, le nombre de lignes ignorées et le verdict pour chaque événement très en retard (`outputs/part4_late_events.log`). `--queries raw_console,bronze_raw` pour n'afficher qu'une partie des sinks.

### Partie 5 — pipeline de production

```bash
# producteur toujours actif
docker compose exec jupyter spark-submit src/part5_pipeline.py          # Ctrl-C après quelques minutes
docker compose exec jupyter spark-submit src/part5_verify.py --label avant_arret
# attendre 2 minutes (le producteur continue d'écrire dans Kafka)
docker compose exec mc mc ls local/lake/checkpoints/silver_transactions_clean/offsets/
docker compose exec mc mc cat local/lake/checkpoints/silver_transactions_clean/offsets/<dernier>
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group sahlpay-pipeline-silver
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic transactions
docker compose exec jupyter spark-submit src/part5_pipeline.py          # reprend au bon offset ; Ctrl-C une fois rattrapé
docker compose exec jupyter spark-submit src/part5_verify.py --label apres_reprise
docker compose exec mc mc ls --recursive local/lake/ | head -100
```
Spark ne commite pas ses offsets dans Kafka (le checkpoint fait foi) ; pour la comparaison, `part5_pipeline.py` recopie les offsets de la requête silver dans le groupe de supervision `sahlpay-pipeline-silver` après chaque batch (`CURRENT-OFFSET` = checkpoint, `LAG` = retard). `part5_verify.py` affiche la table Delta Gold relue en batch, `DESCRIBE HISTORY`, les offsets du checkpoint et compare Silver à Kafka (doublons = 0, pertes non expliquées = 0) ; l'historique des comptages est conservé dans `outputs/part5_counts.json`.

### Partie 6 — graphes

```bash
docker compose exec jupyter spark-submit src/part6_graphframes.py
docker compose exec jupyter spark-shell -i graphx/GraphXAnalysis.scala
docker compose exec jupyter spark-submit src/part6_compare.py
docker compose exec jupyter spark-submit src/dashboard.py               # outputs/dashboard_conformite.html
```
Le graphe est construit depuis `lake/silver/transactions_clean` (flux de la Partie 5). Pour travailler sur l'historique de 50 000 événements : `--source s3a://lake/silver/transactions_history`. Les seuils sont paramétrables (`--device-min-accounts`, `--collector-min-senders`, `--cycle-min-amount`, …). La vérité terrain des scénarios injectés est `data/fraud_ground_truth.json` (même graine dans les deux modes du producteur).

## Tester le suivi d'un paiement (démo)

Avec le pipeline (`part5_pipeline.py`) et l'ingestion Bronze (`part4_streaming.py --queries bronze_raw`) en cours :
```bash
docker compose exec jupyter python3 producer/send_test_payment.py --tx-id TX-TEST-DEMO01 --city Rabat --amount 1234.56
docker compose exec jupyter spark-submit src/track_payment.py TX-TEST-DEMO01
```
Le paiement est retrouvé dans Kafka (offsets), Bronze (JSON brut), Silver (enrichi avec le commerçant) et dans le KPI Gold de sa fenêtre de 10 minutes.

## Arrêt / remise à zéro

```bash
docker compose down        # conserve le lac MinIO (volume minio-data)
docker compose down -v     # supprime aussi le lac et l'historique Spark
```
