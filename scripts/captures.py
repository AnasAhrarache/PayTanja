"""Captures des pages du tableau de bord (Playwright, navigateur Edge déjà installé sur Windows).

  pip install playwright
  python scripts/captures.py [--dossier docs/captures] [--carte C0042] [--pages temps_reel,qualite]
Sort en erreur si une page affiche une exception.
"""
import argparse
import os
import sys

from playwright.sync_api import sync_playwright

PAGES = {"temps_reel": "", "enquete": "enquete?carte={carte}", "indicateurs": "indicateurs",
         "qualite": "qualite", "systeme": "systeme"}

ap = argparse.ArgumentParser()
ap.add_argument("--url", default="http://localhost:8501/")
ap.add_argument("--dossier", default="docs/captures")
ap.add_argument("--carte", default="C0042")
ap.add_argument("--pages", default=",".join(PAGES))
args = ap.parse_args()
os.makedirs(args.dossier, exist_ok=True)

echecs = 0
with sync_playwright() as p:
    nav = p.chromium.launch(channel="msedge", headless=True)
    noms = args.pages.split(",")
    onglets = {}
    for nom in noms:                              # tous les onglets d'abord : ils chargent en parallèle
        onglets[nom] = nav.new_page(viewport={"width": 1440, "height": 900})
        onglets[nom].goto(args.url + PAGES[nom].format(carte=args.carte), wait_until="domcontentloaded")
    for page in onglets.values():
        page.wait_for_selector(".pt-tete", timeout=40000)
    page.wait_for_timeout(9000)
    for nom, page in onglets.items():
        page.bring_to_front()
        # Streamlit défile dans un conteneur interne : on agrandit la fenêtre à la hauteur du contenu
        haut = page.evaluate("document.querySelector('.block-container').scrollHeight")
        page.screenshot(path=f"{args.dossier}/tableau_de_bord_{nom}.png")
        page.set_viewport_size({"width": 1440, "height": min(4000, haut + 20)})
        page.wait_for_timeout(2000)
        page.screenshot(path=f"{args.dossier}/tableau_de_bord_{nom}_complet.png")
        erreurs = page.locator('[data-testid="stException"]').all_inner_texts()
        bandeaux = page.locator('[data-testid="stAlert"]').all_inner_texts()
        echecs += len(erreurs)
        print(f"{nom} : hauteur {haut}px, exceptions {[e[-300:] for e in erreurs]}, bandeaux {bandeaux}")
    nav.close()
sys.exit(1 if echecs else 0)
