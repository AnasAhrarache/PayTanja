"""Producteur PayTanja — repris du producteur.py du chapitre 5 et enrichi.

Ajouts par rapport au cours :
  * 500 cartes avec profil (ville, montant moyen), 6 villes avec coordonnées, 100 commerçants ;
  * injection de fraudes connues (4 scénarios), marquées par fraude_injectee/type_fraude ;
  * pseudonymisation HMAC-SHA256 de carte_id dès l'ingestion (si PSEUDO_ACTIF=1) ;
  * cadence régulée (≥ 20 tx/s) et statistiques périodiques.

Fiabilité (inchangée par rapport au cours) : acks=all + enable.idempotence=True
-> pas de perte tant que min.insync.replicas=2 répliques sont en vie, pas de doublon
dû aux réessais. Clé = carte_id -> toutes les transactions d'une carte dans la même
partition, donc dans l'ordre (indispensable aux règles par carte).
"""
import json
import os
import signal
import sys
import time
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from confluent_kafka import Producer  # noqa: E402

from commun.horloge import HorlogeMonotone  # noqa: E402
from commun.pseudo import cle_depuis_env  # noqa: E402
from generateur.simulation import Simulateur  # noqa: E402

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9095")
TOPIC = os.environ.get("TOPIC_TRANSACTIONS", "transactions")


def creer_producteur() -> Producer:
    return Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "zstd",          # compresser les messages
        "linger.ms": 20,                     # attendre 20 ms pour envoyer par lots
        "delivery.timeout.ms": 120000,
    })


class Envoi:
    def __init__(self, producteur: Producer):
        self.p = producteur
        self.stats = {"ok": 0, "erreur": 0, "fraudes": 0}

    def rapport(self, err, msg):
        if err is None:
            self.stats["ok"] += 1
        else:
            self.stats["erreur"] += 1
            print("Échec de livraison :", err, flush=True)

    def envoyer(self, tx: dict, horodatage_ms: int | None = None) -> None:
        # horodatage_ms : CreateTime du message, pris sur l'horloge filtrée (commun/horloge.py)
        # plutôt que sur l'horloge murale brute de la VM, sujette à des sauts de +13 s.
        while True:
            try:
                self.p.produce(TOPIC, key=tx["carte_id"], value=json.dumps(tx, ensure_ascii=False),
                               callback=self.rapport, timestamp=horodatage_ms or 0)
                break
            except BufferError:                 # file locale pleine : on laisse partir des lots
                self.p.poll(0.1)
        if tx["fraude_injectee"]:
            self.stats["fraudes"] += 1
        self.p.poll(0)                          # déclenche les appels à rapport()


def taux_depuis_env() -> dict:
    return {
        "montant_anormal": float(os.environ.get("TAUX_MONTANT", 0.10)),
        "rafale": float(os.environ.get("TAUX_RAFALE", 0.02)),
        "voyage_impossible": float(os.environ.get("TAUX_VOYAGE", 0.05)),
        "commercant_risque": float(os.environ.get("TAUX_COMMERCANT", 0.05)),
    }


def main() -> None:
    tx_s = float(os.environ.get("TX_PAR_SECONDE", 25))
    sim = Simulateur(cle_pseudo=cle_depuis_env(), tx_par_seconde=tx_s, taux=taux_depuis_env())
    envoi = Envoi(creer_producteur())
    arret = {"demande": False}
    signal.signal(signal.SIGTERM, lambda *_: arret.update(demande=True))

    print(f"Producteur PayTanja -> {TOPIC} @ {BOOTSTRAP}, {tx_s} tx/s, "
          f"pseudonymisation={'oui' if sim.cle else 'non'}", flush=True)
    pas = 0.1
    horloge = HorlogeMonotone()          # insensible aux sauts de l'horloge murale (voir commun/horloge.py)
    prochain = horloge.maintenant()
    sim.tick(prochain, pas)
    debut, dernier_log, envoyes_log = time.monotonic(), time.monotonic(), 0
    try:
        iter_max, retard_max = 0.0, 0.0
        while not arret["demande"]:
            t_iter = time.monotonic()
            maintenant = horloge.maintenant()
            for tx in sim.prochaines(maintenant):
                envoi_dt = horloge.maintenant()
                retard_max = max(retard_max, (envoi_dt - datetime.fromisoformat(
                    tx["ts"].replace("Z", "+00:00"))).total_seconds())
                envoi.envoyer(tx, int(envoi_dt.timestamp() * 1000))
            # planifie la tranche suivante dès que la précédente commence
            while (prochain - maintenant).total_seconds() < pas:
                prochain += timedelta(seconds=pas)
                sim.tick(prochain, pas)
            if time.monotonic() - dernier_log >= 10:
                total = envoi.stats["ok"]
                debit = (total - envoyes_log) / (time.monotonic() - dernier_log)
                print(f"[{maintenant:%H:%M:%S}] confirmés={total} erreurs={envoi.stats['erreur']} "
                      f"fraudes_tx={envoi.stats['fraudes']} débit={debit:.1f} tx/s "
                      f"épisodes={sim.stats} itération_max={iter_max:.3f}s "
                      f"retard_envoi_max={retard_max:.3f}s", flush=True)
                dernier_log, envoyes_log = time.monotonic(), total
                iter_max, retard_max = 0.0, 0.0
            time.sleep(0.02)
            iter_max = max(iter_max, time.monotonic() - t_iter)
    except KeyboardInterrupt:
        pass
    finally:
        envoi.p.flush(30)
        duree = time.monotonic() - debut
        print(f"Arrêt. {envoi.stats} en {duree:.0f} s "
              f"({envoi.stats['ok'] / max(duree, 1):.1f} tx/s), épisodes={sim.stats}", flush=True)


if __name__ == "__main__":
    main()
