# -*- coding: utf-8 -*-
"""
pipeline_traduction.py  --  traduction du contenu en anglais
-------------------------------------------------------------
Ajoute une colonne `traduction_en` (traduction anglaise de `contenu`)
au fichier de sortie de analyse_histoire.py.

Fonctionnement :
  1. Lit avec_thematiques.csv
  2. Traduit `contenu` en anglais article par article
     - les articles déjà en anglais sont recopiés tels quels ;
     - les articles longs sont découpés en morceaux <= MAX_CAR caractères
       (limite de l'API : 5000 caractères par requête) ;
     - en cas d'erreur réseau : nouvel essai (jusqu'à MAX_ESSAIS, avec
       pause croissante), puis article laissé vide et on continue.
  3. Sauvegarde tous les TAILLE_LOT articles dans avec_traductions.csv
     -> si le script est interrompu (coupure réseau, PC éteint...),
        il suffit de le RELANCER : il relit le fichier de sortie et ne
        traduit que les articles restants (clé = colonne `lien`).

Utilisation :
    python pipeline_traduction.py

Durée estimée : plusieurs heures pour 14 116 articles (requêtes web
espacées d'une PAUSE de 0,5 s pour ne pas être bloqué par Google).
Laisser tourner ; la reprise est garantie.

NB : la traduction automatique est imparfaite (noms propres, syntaxe
turque agglutinante) : prévoir un usage d'exploration, pas de référence.
"""

import os
import re
import time
import pandas as pd

try:
    from tqdm import tqdm           # barres de progression
except ImportError:
    tqdm = None

from deep_translator import GoogleTranslator

# =====================================================================
# 1. PARAMÈTRES
# =====================================================================

FICHIER_ENTREE = "avec_thematiques.csv"   # sortie de analyse_histoire.py
FICHIER_SORTIE = "avec_traductions.csv"   # même contenu + colonne traduction_en
COL_CONTENU = "contenu"
COL_LANGUE = "langue"
COL_CLE = "lien"          # clé unique pour la reprise (1 URL = 1 article)
COL_TRAD = "traduction_en"

TAILLE_LOT = 200          # sauvegarde intermédiaire tous les N articles
MAX_CAR = 4500            # taille max d'un morceau (< limite 5000 de Google)
PAUSE = 1               # pause entre 2 requêtes (anti-blocage, en s)
MAX_ESSAIS = 3            # tentatives par morceau avant abandon

# =====================================================================
# 2. PRÉPARATION
# =====================================================================

df = pd.read_csv(FICHIER_ENTREE)
print(f"Corpus chargé : {len(df)} articles")

# Reprise : si la sortie existe déjà, on récupère les traductions faites.
if os.path.exists(FICHIER_SORTIE):
    anciens = pd.read_csv(FICHIER_SORTIE)
    if COL_CLE in anciens.columns and COL_TRAD in anciens.columns:
        trad_avant = anciens[COL_TRAD].notna().sum()
        df = df.merge(anciens[[COL_CLE, COL_TRAD]], on=COL_CLE, how="left")
        print(f"Reprise : {trad_avant} traductions déjà présentes, "
              f"{df[COL_TRAD].isna().sum()} articles restants")
    else:
        print("Fichier de sortie non compatible, on repart de zéro")
else:
    df[COL_TRAD] = None

if COL_CLE not in df.columns:
    raise SystemExit(f"Colonne '{COL_CLE}' absente : impossible d'assurer la reprise")

traducteur = GoogleTranslator(source="auto", target="en")

# =====================================================================
# 3. OUTILS
# =========    ============================================================

def decouper(texte, max_car=MAX_CAR):
    """Découpe un texte en morceaux <= max_car, de préférence en fin de
    phrase (les phrases géantes sont coupées brutalement en dernier recours)."""
    texte = str(texte).strip()
    if len(texte) <= max_car:
        return [texte]
    morceaux, courant = [], ""
    for phrase in re.split(r"(?<=[.!?…])\s+", texte):
        while len(phrase) > max_car:                    # phrase géante
            morceaux.append(phrase[:max_car])
            phrase = phrase[max_car:]
        if len(courant) + len(phrase) + 1 <= max_car:
            courant = (courant + " " + phrase).strip()
        else:
            if courant:
                morceaux.append(courant)
            courant = phrase
    if courant:
        morceaux.append(courant)
    return morceaux

def traduire_texte(texte):
    """Traduit un texte (quelle que soit sa langue) vers l'anglais.
    Renvoie None en cas d'échec après MAX_ESSAIS tentatives."""
    resultat = []
    for morceau in decouper(texte):
        for essai in range(1, MAX_ESSAIS + 1):
            try:
                resultat.append(traducteur.translate(morceau) or "")
                break
            except Exception as e:
                if essai == MAX_ESSAIS:
                    print(f"\n  abandon après {MAX_ESSAIS} essais : {type(e).__name__}")
                    return None
                time.sleep(2 * essai)               # pause croissante
        time.sleep(PAUSE)                           # anti-blocage Google
    return " ".join(resultat).strip()

# =====================================================================
# 4. TRADUCTION
# =====================================================================

restants = df.index[df[COL_TRAD].isna()].tolist()
print(f"Articles à traduire : {len(restants)}")

iterateur = (tqdm(restants, desc="Traduction", unit="article")
             if tqdm is not None else restants)

echecs = 0
for deja_faits, i in enumerate(iterateur, 1):
    langue = str(df.at[i, COL_LANGUE]).lower() if pd.notna(df.at[i, COL_LANGUE]) else "tr"
    contenu = df.at[i, COL_CONTENU]

    if langue == "en":                       # déjà en anglais : on recopie
        df.at[i, COL_TRAD] = str(contenu).strip()
    else:
        trad = traduire_texte(contenu)
        if trad is None:
            echecs += 1
        else:
            df.at[i, COL_TRAD] = trad

    if deja_faits % TAILLE_LOT == 0:         # sauvegarde intermédiaire
        df.to_csv(FICHIER_SORTIE, index=False, encoding="utf-8-sig")
        print(f"  sauvegarde intermédiaire : {deja_faits}/{len(restants)} "
              f"({echecs} échec(s))")

# =====================================================================
# 5. SAUVEGARDE FINALE
# =====================================================================

df.to_csv(FICHIER_SORTIE, index=False, encoding="utf-8-sig")
n_ok = df[COL_TRAD].notna().sum()
print("\n" + "=" * 60)
print(f"Terminé : {n_ok}/{len(df)} traductions dans {FICHIER_SORTIE} "
      f"({echecs} échec(s) — relancer le script pour les retenter)")
print("=" * 60)