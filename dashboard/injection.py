"""Injection d'une fraude à la demande, pour la démonstration.

Réutilise le simulateur et le producteur fiable du générateur (acks=all, idempotence) : la
transaction suit exactement le même chemin que les autres, la détection n'est pas prévenue.
"""
import threading
import time

from commun.horloge import HorlogeMonotone
from commun.pseudo import cle_depuis_env, pseudonymiser
from commun.referentiel import CARTES
from dashboard.flux import Flux


def carte_en_clair(saisie: str) -> str | None:
    """Accepte C0042 ou un pseudonyme P…, et renvoie l'identifiant en clair (None si inconnu)."""
    s = saisie.strip()
    if s.upper() in CARTES:
        return s.upper()
    cle = cle_depuis_env()
    return next((c for c in CARTES if pseudonymiser(c, cle) == s), None)


def injecter(etat: Flux, type_fraude: str, carte: str) -> dict:
    """Lance l'épisode dans un thread (une rafale dure ~16 s) et renvoie sa fiche de suivi."""
    from generateur.producteur import Envoi, creer_producteur
    from generateur.simulation import Simulateur

    cle = cle_depuis_env()
    sim = Simulateur(cle_pseudo=cle, tx_par_seconde=0, taux={}, delai_voyage_max_s=12)
    fiche = {"type": type_fraude, "carte": pseudonymiser(carte, cle), "tx_ids": set(), "alerte": None,
             "debut": time.time(), "fin_envoi": None, "erreur": "", "vue": False}

    def envoyer():
        try:
            envoi, horloge = Envoi(creer_producteur()), HorlogeMonotone()
            sim.injecter(type_fraude, horloge.maintenant(), carte=carte)
            while sim._file:
                for tx in sim.prochaines(horloge.maintenant()):
                    fiche["tx_ids"].add(tx["tx_id"])
                    envoi.envoyer(tx, int(horloge.maintenant().timestamp() * 1000))
                time.sleep(0.02)
            if envoi.p.flush(20) or envoi.stats["erreur"]:
                fiche["erreur"] = "Kafka n'a pas acquitté toutes les transactions"
        except Exception as e:
            fiche["erreur"] = f"{type(e).__name__} : {e}"
        fiche["fin_envoi"] = time.time()

    with etat.verrou:
        etat.injections.append(fiche)
    threading.Thread(target=envoyer, daemon=True).start()
    return fiche
