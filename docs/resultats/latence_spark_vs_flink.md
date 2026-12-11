| Moteur (règle rafale) | Alertes | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|
| Spark Structured Streaming (micro-batch) | 291 | 2435 ms | 3552 ms | 4222 ms | 4429 ms |
| Flink SQL (OVER, event time) | 779 | 1708 ms | 2237 ms | 2478 ms | 2725 ms |

Mesure simultanée de 180 s sur la règle rafale (`flink/lancer_flink.sh`). La latence est l'écart entre l'horodatage Kafka de l'alerte et celui de la transaction.

**Lecture des résultats**

- **Flink est plus rapide, sans descendre sous la seconde.** Une fenêtre `OVER ... RANGE INTERVAL '1' MINUTE PRECEDING` en event time n'émet une ligne qu'une fois que le watermark a dépassé son horodatage. La latence comprend donc le retard toléré par le watermark (`ts_evt - INTERVAL '1' SECOND`), plus la période d'émission des watermarks (200 ms) et le temps de traitement. Avec un watermark de 0 s, on gagnerait environ 1 s au prix des données en retard.
- **Spark paie le cycle du micro-batch.** Chaque lot lit Kafka, met à jour l'état, écrit le checkpoint, publie les alertes puis valide les offsets.
- **Le nombre d'alertes diffère.** Flink en émet plus (779 contre 291) : la requête SQL signale chaque transaction dont la fenêtre dépasse 5. Spark, lui, n'émet qu'une alerte par épisode (déduplication dans l'état). Une version Flink équivalente demanderait `MATCH_RECOGNIZE` ou une `KeyedProcessFunction` à état.
