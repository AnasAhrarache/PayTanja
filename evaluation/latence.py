"""Mesure de la latence de détection en direct (consommateur Kafka).

Définition retenue (la plus rigoureuse sur cette machine) :
    latence = horodatage Kafka de l'alerte - horodatage Kafka de la transaction
Les deux horodatages (CreateTime) sont posés par les producteurs (générateur, Spark)
avec la même horloge noyau de la VM Docker : pas de comparaison entre deux ancrages
d'horloge différents. On y ajoute le retard générateur (event time -> envoi), mesuré
séparément par le producteur (≤ 25 ms, cf. ses logs « retard_envoi_max »).

On rapporte aussi, pour information, la latence « event time -> réception » vue par ce
consommateur (horloge filtrée, cf. commun/horloge.py) : elle est sensible au défaut
d'horloge de la VM (écart d'ancrage de 1 à 3 s possible entre conteneurs).

  python evaluation/latence.py --topic alertes --duree 120 --sortie docs/resultats/latence_spark.json
  python evaluation/latence.py --topic alertes_flink --duree 120 --sortie docs/resultats/latence_flink.json
"""
import argparse
import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Consumer

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from commun.horloge import HorlogeMonotone  # noqa: E402

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9095")


def ts_ms(iso: str) -> int:
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1000)


def centile(valeurs: list[float], p: float) -> float:
    v = sorted(valeurs)
    if not v:
        return float("nan")
    k = (len(v) - 1) * p
    i = int(k)
    return v[i] if i + 1 >= len(v) else v[i] + (v[i + 1] - v[i]) * (k - i)


def resume(v):
    if not v:
        return {"n": 0}
    return {"n": len(v), "p50_ms": round(centile(v, .5)), "p95_ms": round(centile(v, .95)),
            "p99_ms": round(centile(v, .99)), "min_ms": min(v), "max_ms": max(v),
            "moyenne_ms": round(sum(v) / len(v)),
            "part_sous_5s": round(sum(1 for x in v if x < 5000) / len(v), 4)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", default="alertes")
    ap.add_argument("--duree", type=int, default=120, help="secondes d'écoute")
    ap.add_argument("--regle", default=None, help="filtrer une règle")
    ap.add_argument("--sortie", default=None)
    args = ap.parse_args()

    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"latence-{uuid.uuid4()}",
                  "auto.offset.reset": "latest", "enable.auto.commit": False})
    c.subscribe(["transactions", args.topic])
    horloge = HorlogeMonotone()
    tx_kafka: dict[str, int] = {}
    en_attente: list[tuple[str, int, str, int]] = []      # alertes reçues avant leur transaction
    lat_kafka, lat_recep, par_regle = [], [], {}
    fin = time.monotonic() + args.duree
    while time.monotonic() < fin or (en_attente and time.monotonic() < fin + 10):
        msg = c.poll(0.2)
        if msg is None or msg.error():
            continue
        if msg.topic() == "transactions":
            tx_kafka[json.loads(msg.value())["tx_id"]] = msg.timestamp()[1]
            continue
        if time.monotonic() >= fin:
            continue
        a = json.loads(msg.value())
        if args.regle and a.get("regle") != args.regle:
            continue
        lat_recep.append(int(horloge.maintenant().timestamp() * 1000) - ts_ms(a["ts"]))
        en_attente.append((a["tx_id"], msg.timestamp()[1], a.get("regle", "?"), 0))
        reste = []
        for tx_id, t_alerte, regle, _ in en_attente:
            if tx_id in tx_kafka:
                d = t_alerte - tx_kafka[tx_id]
                lat_kafka.append(d)
                par_regle.setdefault(regle, []).append(d)
            else:
                reste.append((tx_id, t_alerte, regle, 0))
        en_attente = reste
    c.close()

    res = {"topic": args.topic, "duree_s": args.duree, "mesure_le": datetime.now(timezone.utc).isoformat(),
           "definition": "CreateTime(alerte) - CreateTime(transaction), même horloge noyau",
           "latence_kafka_a_kafka": resume(lat_kafka),
           "latence_event_time_a_reception": resume(lat_recep),
           "alertes_sans_transaction_vue": len(en_attente),
           "par_regle": {r: resume(v) for r, v in par_regle.items()}}
    print(json.dumps(res, indent=2, ensure_ascii=False))
    if args.sortie:
        os.makedirs(os.path.dirname(args.sortie) or ".", exist_ok=True)
        with open(args.sortie, "w", encoding="utf-8") as f:
            json.dump(res, f, indent=2, ensure_ascii=False)
    sys.exit(0 if lat_kafka else 1)


if __name__ == "__main__":
    main()
