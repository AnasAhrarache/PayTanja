"""Pseudonymisation de carte_id par HMAC-SHA256 à clé secrète (bonus loi 09-08).

Le pseudonyme est déterministe (même carte -> même pseudonyme) : les règles par
carte (rafale, voyage, moyenne) fonctionnent donc sans jamais voir l'identifiant
réel. Sans la clé (stockée dans .env, jamais commitée), on ne peut ni retrouver
la carte ni recalculer le pseudonyme d'une carte connue (contrairement à un
simple SHA-256, vulnérable à une attaque par dictionnaire sur 500 identifiants).
"""
import hashlib
import hmac
import os


def cle_depuis_env() -> bytes | None:
    """Retourne la clé si la pseudonymisation est active, sinon None."""
    if os.environ.get("PSEUDO_ACTIF", "0") != "1":
        return None
    cle = os.environ.get("PSEUDO_CLE", "")
    if len(cle) < 32 or cle.startswith("remplacer"):
        raise RuntimeError("PSEUDO_ACTIF=1 mais PSEUDO_CLE absente ou trop courte (voir .env.example)")
    return cle.encode("utf-8")


def pseudonymiser(carte_id: str, cle: bytes | None) -> str:
    """C0042 -> 'P' + 16 premiers caractères hex du HMAC (64 bits, sans collision sur 500 cartes)."""
    if cle is None:
        return carte_id
    return "P" + hmac.new(cle, carte_id.encode("utf-8"), hashlib.sha256).hexdigest()[:16]
