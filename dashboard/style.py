"""Apparence commune : couleurs, CSS, formats français, cartes KPI, badges, thème Plotly."""
import html
import json
import os
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import plotly.graph_objects as go
import streamlit as st

FUSEAU = ZoneInfo("Africa/Casablanca")
FOND, SURFACE, BORDURE = "#0c111d", "#141b2b", "#253047"
TEXTE, DISCRET, ACCENT = "#e8ecf4", "#93a0b8", "#9887ef"
OK, ALERTE, PANNE = "#0aac23", "#d28e05", "#eb6263"

# Une couleur par règle, la même partout (badges, courbes, carte). Palette contrôlée pour
# le contraste sur fond sombre et pour les daltonismes ; le nom est toujours affiché à côté.
REGLES = {
    "rafale": ("Rafale", "#338ced"),
    "montant_anormal": ("Montant anormal", "#e76624"),
    "voyage_impossible": ("Voyage impossible", "#00a888"),
    "commercant_risque": ("Commerçant à risque", "#d28e05"),
    "rafale_adaptative": ("Rafale adaptative", "#e24d8b"),
}


def nom_regle(r: str) -> str:
    return REGLES.get(r, (r, DISCRET))[0]


def couleur_regle(r: str) -> str:
    return REGLES.get(r, (r, DISCRET))[1]


# ------------------------------------------------------------------ formats français
def nombre(x, decimales: int = 0, unite: str = "") -> str:
    """1234.5 -> « 1 234,5 » (espace fine insécable pour les milliers)."""
    if x is None or x != x:
        return "—"
    s = f"{x:,.{decimales}f}".replace(",", "\u202f").replace(".", ",")
    return f"{s}\u00a0{unite}" if unite else s


def pourcent(x, decimales: int = 1) -> str:
    return "—" if x is None or x != x else nombre(100 * x, decimales, "%")


def duree(secondes) -> str:
    if secondes is None:
        return "—"
    s = max(0, int(secondes))
    if s < 60:
        return f"{s} s"
    if s < 3600:
        return f"{s // 60} min"
    return f"{s // 3600} h {s % 3600 // 60:02d}" if s < 86400 else f"{s // 86400} j"


def heure_locale(ms: float | None = None, fmt: str = "%H:%M:%S") -> str:
    d = datetime.now(timezone.utc) if ms is None else datetime.fromtimestamp(ms / 1000, timezone.utc)
    return d.astimezone(FUSEAU).strftime(fmt)


# ------------------------------------------------------------------ CSS
CSS = f"""
<style>
#MainMenu, footer, [data-testid="stToolbar"], [data-testid="stDecoration"],
[data-testid="stStatusWidget"], [data-testid="stHeader"] {{display:none !important;}}
.block-container {{padding:1.4rem 2.2rem 3rem; max-width:1500px;}}
[data-testid="stSidebar"] {{background:#0a0e18; border-right:1px solid {BORDURE};}}
[data-testid="stSidebarNav"] a {{border-radius:8px;}}
h1,h2,h3 {{letter-spacing:-.01em;}}
/* pas de voile gris pendant les rafraîchissements automatiques */
[data-stale="true"] {{opacity:1 !important; transition:none !important;}}
[data-testid="stVerticalBlockBorderWrapper"]:has(> div > [class*="st-key-pt_"]) {{
  background:{SURFACE}; border-color:{BORDURE} !important; border-radius:14px;}}
[data-testid="stSidebar"][aria-expanded="true"] {{min-width:232px !important; max-width:232px !important;}}
[data-testid="stMarkdownContainer"] code {{color:#c9beff !important; background:#1f2a40 !important;}}
.stButton button {{border-color:{BORDURE}; background:#1a2336; border-radius:9px;}}
.stButton button:hover {{border-color:{ACCENT}; color:{TEXTE};}}
.pt-tete {{display:flex; justify-content:space-between; align-items:center; gap:1rem; flex-wrap:wrap;
  padding-bottom:1rem; margin-bottom:.4rem; border-bottom:1px solid {BORDURE};}}
.pt-marque {{font-size:1.32rem; font-weight:700; color:{TEXTE};}}
.pt-marque span {{color:{DISCRET}; font-weight:400;}}
.pt-pastilles {{display:flex; gap:.5rem; flex-wrap:wrap; align-items:center;}}
.pt-pastille {{display:inline-flex; align-items:center; gap:.45rem; padding:.28rem .7rem; font-size:.8rem;
  border:1px solid {BORDURE}; border-radius:99px; background:{SURFACE}; color:{TEXTE}; white-space:nowrap;}}
.pt-pastille i {{width:8px; height:8px; border-radius:50%; display:inline-block;}}
.pt-pastille em {{font-style:normal; color:{DISCRET};}}
.pt-kpis {{display:grid; grid-template-columns:repeat(auto-fit,minmax(165px,1fr)); gap:.9rem; margin:.3rem 0 .4rem;}}
.pt-kpi {{background:{SURFACE}; border:1px solid {BORDURE}; border-radius:14px; padding:.9rem 1rem .7rem;}}
.pt-kpi .l {{font-size:.8rem; color:{DISCRET};}}
.pt-kpi .v {{font-size:1.75rem; font-weight:650; color:{TEXTE}; line-height:1.25; white-space:nowrap;}}
.pt-kpi .d {{font-size:.76rem; color:{DISCRET}; min-height:1.1rem;}}
.pt-kpi svg {{display:block; width:100%; height:30px; margin-top:.3rem;}}
.pt-badge {{display:inline-flex; align-items:center; gap:.4rem; padding:.14rem .55rem; border-radius:6px;
  font-size:.78rem; font-weight:600; color:{TEXTE}; white-space:nowrap;}}
.pt-badge i {{width:8px; height:8px; border-radius:2px;}}
.pt-titre {{font-size:1rem; font-weight:650; color:{TEXTE};}}
.pt-sous {{font-size:.82rem; color:{DISCRET}; margin-bottom:.2rem;}}
.pt-table {{overflow:auto; border:1px solid {BORDURE}; border-radius:12px; background:{SURFACE}; margin-bottom:.9rem;}}
.pt-table table {{width:100%; border-collapse:collapse; font-size:.84rem; margin:0;}}
.pt-table th {{position:sticky; top:0; background:#1a2336; color:{DISCRET}; font-weight:500; text-align:left;
  padding:.55rem .6rem; border:0; white-space:nowrap; z-index:1;}}
.pt-table td {{padding:.42rem .6rem; border:0; border-top:1px solid {BORDURE}; white-space:nowrap;}}
.pt-table td.n, .pt-table th.n {{text-align:right; font-variant-numeric:tabular-nums;}}
.pt-table tr.neuf td {{background:rgba(152,135,239,.18);}}
.pt-table a {{color:{TEXTE}; text-decoration:underline; text-decoration-color:{ACCENT}; text-underline-offset:3px;}}
.pt-barre {{display:inline-block; width:62px; height:6px; border-radius:3px; background:{BORDURE};
  vertical-align:middle; margin-right:.5rem;}}
.pt-barre b {{display:block; height:6px; border-radius:3px; background:{ACCENT};}}
.pt-vide {{color:{DISCRET}; padding:1.6rem; text-align:center;}}
</style>
"""


def h(x) -> str:
    return html.escape("" if x is None else str(x))


def bloc(contenu: str) -> None:
    st.markdown(contenu, unsafe_allow_html=True)


def titre(texte: str, sous: str = "") -> None:
    bloc(f'<div class="pt-titre">{h(texte)}</div>' + (f'<div class="pt-sous">{h(sous)}</div>' if sous else ""))


def panneau(cle: str, parent=st):
    """Bloc encadré. La clé (préfixe pt_) sert d'accroche au CSS."""
    return parent.container(border=True, key=f"pt_{cle}")


def badge(regle: str) -> str:
    c = couleur_regle(regle)
    return f'<span class="pt-badge" style="background:{c}2e"><i style="background:{c}"></i>{h(nom_regle(regle))}</span>'


def pastille(etat: bool | None, nom: str, detail: str) -> str:
    c = {True: OK, False: PANNE, None: ALERTE}[etat]
    return f'<span class="pt-pastille"><i style="background:{c}"></i>{h(nom)} <em>{h(detail)}</em></span>'


def barre_score(score) -> str:
    s = min(1.0, max(0.0, float(score or 0)))
    return f'<span class="pt-barre"><b style="width:{100 * s:.0f}%"></b></span>{nombre(s, 2)}'


def table(entetes: list[tuple[str, bool]], lignes: list, hauteur: int = 460, vide: str = "Aucune donnée") -> None:
    """entetes : (libellé, numérique ?). lignes : listes de cellules HTML, ou (cellules, classe CSS)."""
    if not lignes:
        bloc(f'<div class="pt-table"><div class="pt-vide">{h(vide)}</div></div>')
        return
    th = "".join(f'<th class="{"n" if n else ""}">{h(t)}</th>' for t, n in entetes)
    corps = []
    for lg in lignes:
        cellules, classe = lg if isinstance(lg, tuple) else (lg, "")
        corps.append(f'<tr class="{classe}">' + "".join(
            f'<td class="{"n" if n else ""}">{c}</td>' for c, (_, n) in zip(cellules, entetes)) + "</tr>")
    bloc(f'<div class="pt-table" style="max-height:{hauteur}px"><table><thead><tr>{th}</tr></thead>'
         f'<tbody>{"".join(corps)}</tbody></table></div>')


def _tendance(valeurs: list[float]) -> str:
    v = [x for x in valeurs if x is not None]
    if len(v) < 2:
        return '<svg viewBox="0 0 100 30"></svg>'
    mini, maxi = min(v), max(v)
    e = (maxi - mini) or 1
    pts = " ".join(f"{100 * i / (len(v) - 1):.1f},{27 - 24 * (x - mini) / e:.1f}" for i, x in enumerate(v))
    return (f'<svg viewBox="0 0 100 30" preserveAspectRatio="none"><polygon points="0,30 {pts} 100,30" '
            f'fill="{ACCENT}22"/><polyline points="{pts}" fill="none" stroke="{ACCENT}" stroke-width="2" '
            f'vector-effect="non-scaling-stroke" stroke-linejoin="round"/></svg>')


def kpis(cartes: list[dict]) -> None:
    """cartes : {label, valeur, detail, serie}."""
    bloc('<div class="pt-kpis">' + "".join(
        f'<div class="pt-kpi"><div class="l">{h(c["label"])}</div><div class="v">{h(c["valeur"])}</div>'
        f'<div class="d">{h(c.get("detail", ""))}</div>{_tendance(c["serie"]) if "serie" in c else ""}</div>'
        for c in cartes) + "</div>")


# ------------------------------------------------------------------ Plotly
def transparent(hexa: str, alpha: float) -> str:
    return f"rgba({int(hexa[1:3], 16)},{int(hexa[3:5], 16)},{int(hexa[5:7], 16)},{alpha})"


def figure(hauteur: int = 300, **mise_en_page) -> go.Figure:
    axe = dict(gridcolor=BORDURE, zeroline=False, linecolor=BORDURE, automargin=True,
               tickfont=dict(color=DISCRET), title=dict(font=dict(color=DISCRET), standoff=8))
    f = go.Figure()
    f.update_layout(
        height=hauteur, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", separators=",\u202f",
        font=dict(color=TEXTE, size=13), margin=dict(l=10, r=10, t=30, b=10),
        legend=dict(orientation="h", traceorder="normal", y=1.02, yanchor="bottom", x=0, title=None, font=dict(color=TEXTE)),
        hoverlabel=dict(bgcolor="#1a2336", bordercolor=BORDURE, font=dict(color=TEXTE)),
        xaxis=axe, yaxis=axe, uirevision="fixe")
    f.update_layout(**mise_en_page)
    return f


def tracer(f: go.Figure, cle: str) -> None:
    f.update_xaxes(title_font=dict(color=DISCRET, size=12))
    f.update_yaxes(title_font=dict(color=DISCRET, size=12))
    st.plotly_chart(f, use_container_width=True, key=cle, theme=None,
                    config={"displayModeBar": False, "scrollZoom": False})


@st.cache_data
def _cotes() -> list:
    with open(os.path.join(os.path.dirname(__file__), "assets", "cotes.json"), encoding="utf-8") as fic:
        return json.load(fic)["polygones"]


def carte_maroc(hauteur: int = 430) -> go.Figure:
    """Fond de carte dessiné à partir d'un fichier local (trait de côte Natural Earth).

    Pas de tuiles OpenStreetMap : la carte s'affiche même sans Internet pendant la démo.
    """
    f = figure(hauteur, margin=dict(l=0, r=0, t=26, b=0))
    for poly in _cotes():
        f.add_trace(go.Scatter(x=[p[0] for p in poly], y=[p[1] for p in poly], mode="lines", fill="toself",
                               fillcolor="#1f2a40", line=dict(color="#3b4a68", width=1),
                               hoverinfo="skip", showlegend=False))
    # 1 degré de longitude = cos(33°) ≈ 0,84 degré de latitude
    f.update_xaxes(range=[-12.2, -2.6], visible=False, fixedrange=True, constrain="domain")
    f.update_yaxes(range=[29.4, 36.6], visible=False, fixedrange=True, scaleanchor="x", scaleratio=1.19)
    return f


def arc(a: tuple, b: tuple, n: int = 24) -> tuple[list, list]:
    """Courbe (Bézier) entre deux villes (lat, lon) -> (lons, lats)."""
    (la1, lo1), (la2, lo2) = a, b
    cx, cy = (lo1 + lo2) / 2 - (la2 - la1) * .22, (la1 + la2) / 2 + (lo2 - lo1) * .22
    t = [i / n for i in range(n + 1)]
    return ([(1 - u) ** 2 * lo1 + 2 * u * (1 - u) * cx + u * u * lo2 for u in t],
            [(1 - u) ** 2 * la1 + 2 * u * (1 - u) * cy + u * u * la2 for u in t])
