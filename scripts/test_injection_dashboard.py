"""Test de bout en bout : injecte les 4 fraudes depuis le tableau de bord et vérifie que
chacune est détectée, avec sa latence (clics réels dans un navigateur, Playwright + Edge).

  python scripts/test_injection_dashboard.py [--sortie docs/resultats/injection_dashboard.json]
"""
import argparse
import json
import re
import sys
import time

from playwright.sync_api import sync_playwright

BOUTONS = ["Montant anormal", "Rafale", "Voyage impossible", "Commerçant à risque"]
ap = argparse.ArgumentParser()
ap.add_argument("--url", default="http://localhost:8501/")
ap.add_argument("--sortie")
ap.add_argument("--capture")
args = ap.parse_args()

resultats = {}
with sync_playwright() as p:
    nav = p.chromium.launch(channel="msedge", headless=True)
    page = nav.new_page(viewport={"width": 1440, "height": 900})
    page.goto(args.url)
    for b in BOUTONS:
        page.get_by_role("button", name=b, exact=True).click(timeout=40000)
        page.wait_for_timeout(1500)
    suivi = page.locator(".pt-table").filter(has_text="Fraude injectée")
    fin = time.monotonic() + 60
    while time.monotonic() < fin and len(resultats) < 4:
        for ligne in suivi.locator("tbody tr").all_inner_texts():
            m = re.search(r"Détectée en ([\d,]+)", ligne)
            for b in BOUTONS:
                if b in ligne and m:
                    resultats[b] = float(m[1].replace(",", "."))
        page.wait_for_timeout(500)
    print(suivi.inner_text())
    if args.capture:
        page.wait_for_timeout(1500)
        page.screenshot(path=args.capture)
    nav.close()
print(json.dumps({"latence_s": resultats}, ensure_ascii=False))
if args.sortie:
    with open(args.sortie, "w", encoding="utf-8") as f:
        json.dump({"latence_s": resultats}, f, ensure_ascii=False, indent=2)
ok = len(resultats) == 4 and all(v < 5 for v in resultats.values())
print("INJECTION :", "OK (4 fraudes détectées en moins de 5 s)" if ok else "ÉCHEC")
sys.exit(0 if ok else 1)
