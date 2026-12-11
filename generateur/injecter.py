"""Injection manuelle de fraudes pour la démonstration.

Exemples :
  python generateur/injecter.py --type rafale --nombre 2
  python generateur/injecter.py --type voyage_impossible --carte C0042
  python generateur/injecter.py --type tous

Utilise la même logique de simulation que le producteur (mêmes profils de cartes),
avec un voyage impossible resserré (5 à 20 s) pour qu'il soit visible en direct.
"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from commun.horloge import HorlogeMonotone  # noqa: E402
from commun.pseudo import cle_depuis_env, pseudonymiser  # noqa: E402
from generateur.producteur import Envoi, creer_producteur  # noqa: E402
from generateur.simulation import TYPES_FRAUDE, Simulateur  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--type", default="tous", choices=list(TYPES_FRAUDE) + ["tous"])
    ap.add_argument("--nombre", type=int, default=1)
    ap.add_argument("--carte", default=None, help="identifiant en clair, ex. C0042")
    args = ap.parse_args()

    cle = cle_depuis_env()
    sim = Simulateur(cle_pseudo=cle, tx_par_seconde=0, taux={}, delai_voyage_max_s=20)
    envoi = Envoi(creer_producteur())
    types = list(TYPES_FRAUDE) if args.type == "tous" else [args.type]
    horloge = HorlogeMonotone()
    maintenant = horloge.maintenant()
    for t in types:
        for _ in range(args.nombre):
            scen = sim.injecter(t, maintenant, carte=args.carte)
            print(f"épisode {t} planifié : scenario_id={scen}"
                  + (f" carte={args.carte} -> {pseudonymiser(args.carte, cle)}" if args.carte else ""))
    while sim._file:
        for tx in sim.prochaines(horloge.maintenant()):
            envoi.envoyer(tx, int(horloge.maintenant().timestamp() * 1000))
            print(f"  envoyé {tx['ts']} {tx['type_fraude'] or 'légitime':18} carte={tx['carte_id']} "
                  f"{tx['montant']:>9.2f} MAD {tx['ville']:<10} {tx['commercant_id']} tx_id={tx['tx_id']}")
        time.sleep(0.05)
    envoi.p.flush(30)
    print("Terminé :", envoi.stats)


if __name__ == "__main__":
    main()
