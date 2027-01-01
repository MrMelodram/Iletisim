# -*- coding: utf-8 -*-
"""
analyse_histoire.py  --  version 10
-----------------------------------
Historique des corrections (vérifiées sur échantillons réels) :
  v10 (échantillon 8, 7402 articles, vérification INTÉGRALE) :
    - FP éliminés (68) : "tarihi itibarıyla" (20 art.), usage-dates
      "2021 tarihi" (18), rhétorique "tarihi gün/dönüm noktası/başarı/
      zafer/ilk" (5+), "kullanma tarihi" (médicaments périmés), homonymes
      des hommes politiques : bare "Gürsel" (11/11 FP : Gürsel Baran,
      Gürsel Bedir...), bare "Tuğrul" (8/8 FP : Tuğrul Biltekin,
      Ömer Tuğrul İnançer...), "Turgut Özal Tıp Merkezi/Üniversitesi",
      "Bülent Ecevit Bulvarı/Parkı/Üniversitesi" (→ exclusions).
    - FN corrigés (14) : "Antik Kenti" (Myra, Prusias...), Sarıkamış
      Şehitleri/Harekâtı (campagne de 1914-15, PAS la ville), İstiklal
      Harbi, commémorations "işgalinden kurtuluş" (Havran, İzmit...),
      "kurtuluş günü" (Bandırma). "tarihi geçmiş" nu reste VALIDÉ
      ("12 bin yıllık tarihi geçmişiyle") : seul "tarihi geçmiş ilaç"
      est exclu.
  v9 (échantillon 7, 6233 articles) :
    - FP éliminés : Vahdettin Özkan (prénom, vali de Konya) ; institution
      "Çanakkale Savaşları Gelibolu Tarihi Alan" ; Selçuklu Belediyesi/
      İlçe/Müze/Sergi (commune de Konya) ; bare "Tuğrul" dans "Ertuğrul"
      (prénoms, Ertuğruloğlu...) ; Sultan Murat Yaylası ; dates usage
      (kullanım/sınav/başvuru tarihi) sur les DEUX branches de tarih* ;
      "öz/aile geçmişi" ; "28 Şubat Perşembe" (date du calendrier).
    - FN corrigés : Büyük Taarruz ; Topkapı Sarayı ; Preveze Deniz Zaferi,
      Barbaros Hayreddin ; Ertuğrul Gazi/Bey/Baba (père d'Osman Ier,
      pré-ottoman légitime) ; höyük, Alacahöyük/Çatalhöyük/Göbeklitepe.
    - v8 (échantillon 6) : générique EN resserré (history/historic/
      civilisation retirés) ; "tarihinde görülmemiş" exclu.
Taux mesurés sur l'échantillon 7 AVANT correction (v8) : FP stricts ~40 %,
FP limites (patrimoine/commémorations) ~27 %, FN ~5 %.

Décisions validées (par l'utilisatrice, après l'échantillon 7) :
  1. Commémorations du 15 juillet ("darbe girişimi") : GARDÉES en post-ottoman.
  2. Générique tr : NE PAS resserrer (le hors-périodes à ~33 % des articles
     histoire est accepté tel quel).
  3. Articles patrimoine/commémoration : GARDÉS comme "histoire".
Part de `avec_lemmes.csv` (produit par le pipeline de lemmatisation, lent)
et fait tout le reste, rapidement :
  1. Chargement du corpus
  2. Définition des regex (nettoyage des formules officielles, générique, périodes)
  3. Classification en 2 étapes : Mentions_histoire d'abord, puis les périodes
     testées UNIQUEMENT sur les articles déjà marqués "histoire"
  4. Statistiques
  5. Nuages de mots par catégorie x langue, sauvegardés dans nuages/

Les regex tournent sur la colonne `contenu` ORIGINALE (pas la lemmatisée) :
noms propres, dates, casse et exclusions par lookbehind ont besoin du texte
de surface. Les nuages de mots, eux, utilisent la colonne `contenu_lemmatise`.
"""

import ast
import math
import os
import re
import pandas as pd
from collections import Counter

try:
    from tqdm import tqdm       # barres de progression
except ImportError:
    tqdm = None                 # le script marche aussi sans tqdm

# =====================================================================
# 1. CHARGEMENT
# =====================================================================

FICHIER_ENTREE = "avec_lemmes.csv"
FICHIER_SORTIE = "avec_thematiques.csv"
DOSSIER_NUAGES = "nuages"
MIN_MOTS = 20          # nb minimal de mots pour dessiner un nuage
FONT_PATH = "C:/Windows/Fonts/arial.ttf"   # police avec glyphes turcs

df = pd.read_csv(FICHIER_ENTREE)
print(f"Corpus chargé : {len(df)} articles")

# =====================================================================
# 2. MOTIFS
# =====================================================================

# On retire d'abord la signature officielle "T.C. ... Başkanlığı", qui
# ne dit rien du contenu de l'article.
FORMULES_OFFICIELLES = re.compile(
    r"T\.?\s*C\.?\s*(?:[A-ZÇĞİÖŞÜ][\wçğıöüÇĞİÖŞÜ]*\s*){0,3}Başkanlığı"
    r"|T\.?\s*C\.?(?=\s)"
    r"|T\.?\s*C\.?\s*(?:[A-ZÇĞİÖŞÜ][\wçğıöüÇĞİÖŞÜ]*\s*){0,3}Cumhurbaşkanlığı"
)

# Contexte obligatoire pour les noms de sultans (évite les prénoms modernes).
SULTANS_CTX_TR = (
    r"((?:(?:sultan|padi[şs]ah|han)\s+)"
    r"(?:Murat(?!\s+Yayla\w*)|Selim|Mehmet|Mehmed|Mustafa|Ahmet|[İi]brahim|Osman|Mahmud|Mahmut)\b"
    r"|\b(?:I{1,3}|IV|VI{1,3}|IX|X)\.\s*"
    r"(?:Murat|Selim|Mehmet|Mehmed|Mustafa|Ahmet|[İi]brahim|Mahmud|Osman)\b)"
)
SULTANS_CTX_FR = (
    r"((?:(?:sultan|padishah)\s+)"
    r"(?:mourad|murad|s[ée]lim|mehemet|mehmed|mahmoud|mustafa|ahmet|osman)\b"
    r"|\b(?:I{1,3}|IV|VI{1,3}|IX|X)\.\s*"
    r"(?:mourad|murad|s[ée]lim|mehemet|mahmoud|mustafa|ahmet|osman)\b)"
)
SULTANS_CTX_EN = (
    r"((?:(?:sultan|padishah)\s+)"
    r"(?:murad|selim|mehmed|mustafa|ahmed|osman|mahmud)\b"
    r"|\b(?:I{1,3}|IV|VI{1,3}|IX|X)\.\s*"
    r"(?:murad|selim|mehmed|mustafa|ahmed|osman|mahmud)\b)"
)

# --- GÉNÉRIQUE : termes qui parlent d'histoire en général, toutes périodes.
# Le regex générique doit être autonome (pas l'union des périodes).
# Corrections v4 (issues de la vérification sur échantillon) :
#   - "tarihinde" précédé d'une date ou d'un mois = usage-date -> exclu
#   - "cumhuriyet tarihinin rekoru", "tarihinin en..." -> exclus
#   - "tarihi bir gün/an/adım..." (rhétorique) -> exclu
#   - "geçmiş" nu (kayıtlara geçmiş, eline geçmiş) -> exige un suffixe
#   - "donanma" supprimé (la marine ACTUELLE ; le contexte ottoman est
#     déjà couvert par "Osmanlı" et "Osmanlı donanması")
#   - "imparatorluk" et "medeniyet" conservés (bruit accepté, vrai signal)
# Corrections v8 (échantillon 6) :
#   - "tarihinde görülmemiş" (boilerplate "services jamais vus dans
#     l'histoire de la Turquie") -> exclu
#   - EN : "history/historic/historical" et "civilisation(s)" RETIRÉS du
#     générique en (76 % des articles en marqués histoire n'avaient QUE
#     ces mots rhétoriques : tribunes d'Erdoğan, bilans, tourisme...).
#     Les vrais signaux (ottoman, empire, dynast*, sultanate, byzantin*,
#     conquest, siege of, middle ages, antiquity + toutes les périodes)
#     suffisent à garder les articles réellement historiques.
# Corrections v10 (échantillon 8, vérification INTÉGRALE des 7 402 lignes) :
#   - "tarihi itibarıyla" (20 art.) et "2021 tarihi" usage-date (18 art.)
#     -> la branche bare tarihi/tarihî reçoit les MÊMES gardes que la
#     branche tarihinde (mois + garde numérique) + lookahead "itibar"
#   - "kullanma tarihi" (médicaments périmés) -> lookbehind ajouté ;
#     "tarihi geçmiş ilaç(lar)" -> lookahead spécifique ("tarihi geçmiş"
#     reste VALIDE ailleurs : "12 bin yıllık tarihi geçmişiyle")
#   - rhétorique de tribune "tarihi gün/dönüm noktası/başarı/zafer/ilk"
#     -> exclus (extension des "tarihi bir gün/an" déjà exclus en v4)
#   - ATTENTION : "tarihi geçmiş" nu reste accepté (majorité légitime).
_EXCL_TARIH = (
    r"(?!\s*(?:rekor|en\b|(?:\(\s*ve\s+do[ğg]al\s*\)\s+|ve\s+do[ğg]al\s+)?g[üu]zellik"
    r"|bir\s+(?:g[üu]n|an|ad[ıi]m|karar|zafer|d[öo]n[üu]m|ba[şs]ar\w*|ilk\w*)|g[öo]r[üu]lmemi[şs]"
    r"|itibar\w*|ilk\w*|g[üu]n(?:ler)?\b|d[öo]n[üu]m\s+nokta\w*|ba[şs]ar\w*|zaf[ae]r"
    r"|ge[çc]mi[şs]\s+ila[çc]\w*))"
)
GENERIC = {
    'tr': (
        r"(?<![\d.]\s)"
        r"(?<!Ocak\s)(?<!Şubat\s)(?<!Mart\s)(?<!Nisan\s)(?<!Mayıs\s)"
        r"(?<!Haziran\s)(?<!Temmuz\s)(?<!Ağustos\s)(?<!Eylül\s)(?<!Ekim\s)"
        r"(?<!Kasım\s)(?<!Aralık\s)"
        r"(?<!kullan[ıi]m\s)(?<!kullanma\s)(?<!s[ıi]nav\s)(?<!ba[şs]vuru\s)"
        r"tarih[İi](?:nde|nin|ndeki|de)?\b"
        + _EXCL_TARIH
        + r"|(?<![\d.]\s)"
        r"(?<!Ocak\s)(?<!Şubat\s)(?<!Mart\s)(?<!Nisan\s)(?<!Mayıs\s)"
        r"(?<!Haziran\s)(?<!Temmuz\s)(?<!Ağustos\s)(?<!Eylül\s)(?<!Ekim\s)"
        r"(?<!Kasım\s)(?<!Aralık\s)"
        r"(?<!kullan[ıi]m\s)(?<!kullanma\s)(?<!s[ıi]nav\s)(?<!ba[şs]vuru\s)tarih[îi]\b"
        + _EXCL_TARIH
        + r"|tarih[çc]e\w*"
        r"|(?<!öz\s)(?<!aile\s)ge[çc]mi[şs](?:te|ten|in\w*|imiz\w*|indeki|leri?)\b"
        r"|imparatorluk\w*|hanedan\w*|medeniyet\w*"
        r"|[Ss]ultanlı[ğg]|[Kk]uşatma\w*|[İi]mparator|[Vv]eşir"
    ),
    'fr': (
        r"historiq?\w*|histoire|pass[ée]\b|imperi\w*|dynastie\w*"
        r"|civilisation\w*|sultanat\w*|si[èe]ge de|conqu[êe]te\w*"
        r"|moyen [âa]ge|antiquité"
    ),
    'en': (
        r"empire\w*|dynast\w*|sultanate\w*"
        r"|siege of|conquest\w*|middle ages|antiquity"
    ),
}

# --- PRÉ-OTTOMAN (Seldjoukides, Byzance, beylicats...)


# Exclusions du terrassement/génie civil pour "kazı" (archéologie vs travaux)


# Mots exclus AVANT kazı dans la phrase (terrassement, infrastructure...)
_KAZI_AVANT = (r"t[üu]nel|baraj|asfalt|dolgu|TBM|metro|Marmaray|cami|fosil\w*|peynir|sulama|in[şs]aat|[şs]antiye"
               r"|makine\w*|makinal\w*|h[ıi]z[ıi]\w*|metre\b|metrek[üu]p"
               r"|Edirne\s+Sarayı|enkaz\w*|Altyap[ıi]\w*|üst\s+yap[ıi]\w*|karayol\w*|D-100|TOKİ|\bsel\b")
# Mots exclus APRÈS kazı dans la phrase
_KAZI_APRES = _KAZI_AVANT
# "kazı" ancré en début de PHRASE + lookaheads immédiats après kazı
# (indispensables pour les formes commençant par kazı : ORAN, meşhur, yapılan)
_KAZI = (r"(?:^|(?<=[.\n])\s*)"
         r"(?!(?:[\s\S]{0,2500}Edirne\s+Sarayı[\s\S]{0,800}(?:Osmanlı|Murat|1450)))"
         r"(?:(?!(?:" + _KAZI_AVANT + r"))[^\n.])*"
         r"\bKaz[ıi](?:lar\w*|s[ıi]n\w*)?\b"
         r"(?!\s+me[şs]hur)(?!\s+makine)(?!\s+ORAN)(?!\s+yap[ıi]lan)(?!\s+Seleksiyonu\b)(?![\s\S]{0,300}fosi\w*)"
         r"(?![^\n.]*(?:" + _KAZI_APRES + r"))")


REGEX_PRE = {
'tr': (
    r"(Sel[çc]uklu(?![^\n.]{0,180}(?:Değerler\s+Eğitimi|Sanat\s+(?:ve\s+)?Tasarım\s+Atölyesi|veli-çocuk|veli\s+çocuk))(?!\s*(?:Belediye\w*|Kaymakam\w*|[İi]l[çc]e\w*|M[üu]ze\w*|Sergi\w*"
    r"|Kongre\s+Merkez\w*|M[üu]ft[üu]l\w*|Atletizm\s+Pist\w*|Pist\w*|ba[şs]ta\s+olmak\s+üzere"
    r"|Gençlik\s+Merkez\w*|Halk\s+Eğitim|M[üu]d[üu]rl[üu]k|Garı|Gari\b|sakin\w*"
    r"|Çiçek\s+Bahçesi|Umut\s+Evi|Şube\w*|Kızılay|Sosyal\s+Tesis\w*|ve\s+Karatay\s+Belediye\w*"
    r"|gönüll\w*|Başkan\w*|Birim\w*|Yüzme\s+Havuz\w*|Vefa\s+Destek\w*|Kütüphan\w*|Şehir\s+Kütüphan\w*|Şivlilik|Çocuk\s+Festival\w*|olarak))"
    r"(?!\s*[/]?\s*(?:\w+\s+){0,5}(?:İlkokul|Ortaokul|Lise\w*|Okul\w*|Mesleki|\d+\.))"
    r"(?!\s*,\s*\w+\s+ve\s+\w+\s+Belediye\w*)"
    r"(?![^\n.]{0,40}(?:Eğitim\s+Vak\w*|Eğitim\s+Merkez\w*|Gençlik\s+Koordinatörü|Değerler\s+Eğitimi?|Yüzme\s+Havuz|Şehir\s+Kütüphane|Vefa\s+Destek|Çocuk\s+Festival|Mesleki\s+Eğitim))"
    r"|Roma [İi]mparatorlu[ğg]u|Antik Roma|Bizans(?!\W{0,3}(?:hevesli\w*|artık\w*|oyun\w*|benzetme\w*|hayran\w*))"
    r"|\bHun(?:lar)?\b(?!\s+(?:Sen|Manet)\b)"
    r"|Orhun\s+(?:Yaz[ıi]tlar|Abideler|An[ıi]tlar|Kitabeler)|Orhun['’](?:da|de|dan|den)"
    r"|G[öo]kt[üu]rk(?:ler|li|Kitabeler\w*|Devlet\w*|dönem\w*|Kağan\w*|Yaz[ıi]t\w*|Abide\w*)"
    r"|O[ğg]uz\s+Ka[ğg]an(?!\s+(?:Usta|Köksal)\b)(?!\s+(?:\w+\s+){1,4}(?:Okul\w*|İlkokul\w*|Ortaokul\w*))"
    r"|O[ğg]uzlar(?!\s+Mahalle)|O[ğg]uzname"
    r"|\bBeylik(?!düzü|ova)(?!\s+tabanca)(?!ten\s+cihan\s+devletine\b)(?!lerini\s+ve\s+akıncıları\b)(?!lerini\s+temsil\s+ettiği\b)(?!ten\s*,\s*Devlete\b)\w*"
    r"|Mo[ğg]ol(?!istan)(?!ca\b)(?![^\n.]{0,40}(?:Mantı|yarış))\w*"
    r"|Karahanl[ıi]|Gazneli"
    r"|Eyy[üu]bi(?!ye\b)(?!yeli\b)\w*(?!\s+(?:Sosyal\s+Tesis|Mahalle\w*|Bulvar\w*|Kütüphan\w*|Anadolu\s+İmam|Anadolu\s+Lise\w*|İlkokul|Ortaokul|Okul\w*|Havaliman\w*))"
    r"(?![^\n.]{0,40}(?:çizgi\s+film|Tarzan))"
    r"|Selahaddin\s+Eyy[üu]bi(?!\s+(?:Sosyal\s+Tesis|Mahalle\w*|Bulvar\w*|Kütüphan\w*|Anadolu\s+İmam|Anadolu\s+Lise\w*|İlkokul|Ortaokul|Okul\w*|Havaliman\w*))"
    r"(?![^\n.]{0,40}(?:çizgi\s+film|Tarzan))"
    r"|Karamano[ğg]lu(?!\s+Mehmetbey\s+[Üü]niversite)"
    r"|Germiyan(?!\s+(?:Sokağı|Sokak|Cadde|Bulvar|Mahalle)\w*)"
    r"|Dan[ıi]şmendl[ıi]"
    r"|Meng[üu][çc]eko[ğg]ullar[ıi]\w*"
    r"|Pe[çc]enek|K[ıi]p[çc]ak|[İi]lhanl[ıi]"
    r"|\bArkeolog(?!lara\s+ve\s+sanat\s+tarihçiler\w*)(?!\w*\s+işidir\b)(?!\w*\s*,\s*geoteknik\b)(?!\w*ındır\b)(?!\w*\s+tarafından\s+incelensin\b)(?!\w*\s+işte\s+az\s+önce\b)\w*|H[öo]y[üu][ğg]\w*|Sarn[ıi][çc](?![\s\S]{0,220}(?:Süleymaniye|Mimar\s+Sinan))\w*"
    r"|(?<!gastronomik bir )(?<!zengin )Mozaik(?![^\n.]{0,100}(?:boyanarak|boyama|süs\s+taşı|çalışma\w*|i[\x27’]?\s+herkes))\w*(?!\s+sanat\w*)(?![^\n.]{0,40}(?:atölye|ergoterapi|drama|hasır|örgü|ipek|dokuma|saf\s+sıvı|filografi|ahşap|oyma|iğne|el\s+işi|üç\s+boyutlu|görsel\w*|süs\s+taşı|boyanarak|hastane))"
    r"|Alacah[öo]y[üu]k|[Çç]atalh[öo]y[üu]k(?!\s+Kadın\w*)|G[öo]beklitepe(?!\s+(?:Kodlama\s+Kit\w*|Kısa\s+Film\s+Festivali|Kültür\s+Sanat\s+Derne[kgğ]\w*))(?!\s*\x22?\s+temas)"
    r"|Antik\s+[Kk]ent\w*"
    r"|" + _KAZI +
    r"|Emir Timur|Timur Han|Timur'un|Tamerlan|Timur\s+Lenk"
    r"|(?<!Hüseyin Avni )(?<!Nadir )(?<!Ali )(?<!Fatma )(?<!Hüseyin )Alparslan"
    r"(?!\s+(?:Bayraktar|Tür[kk]eş|Üniversite\w*|Feribot\w*|KILINÇ|Kurt|Çelebi|Kurtoğlu|Kavaklıoğlu|Şahin|Yazıcı)\b)(?!\s+(?:Kültür\s+Evi|İmam\s+Hatip))"
    r"(?![^\n.]{0,60}(?:kız\s+yurdu|Tekstilkent|Havaliman\w*|Feribot\w*))"
    r"|Alp Arslan"
    r"|Tu[ğg]rul\s+Bey\w*|Sultan\s+Tu[ğg]rul"
    r"|Ertu[ğg]rul\s+(?:Gazi|Bey|Baba)\w*(?!\s+(?:Merkez\w*|Spor|Kulüp|Dernek\w*|Kadın\s+Destek))"
    r"(?![^\n.]{0,60}(?:Kadın\s+Destek|Aile\s+Eğitim\s+Merkez))"
    r"|Melikşah(?!\s+(?:Mahalle\w*|Arslan\b|İlkokul\w*|Ortaokul\w*|Lise\w*|Okul\w*))"
    r"|Nizam[üu]lm[üu]lk|Malazgirt\b(?!\s+(?:Bulvar|Cadde|Sokak|Kongre\w*|Kültür\s+Merkez\w*|ovaların|ovaları|ovası|Belediye\w*|İlçe\w*|ilçe\w*)\w*)(?!\s*(?:Özel\s+Eğitim\w*|Okul\w*))"
    r"(?!\s*,)(?![^\n.]{0,40}(?:Aile\s+Destek\s+Merkez|ADEM|Küçük\s+Sanayi))"
    r"|Ankara Sava[şs][ıi]|(?<!\d)1071(?!\d)(?!\s+Melikşah\s+İlkokul\w*)(?!\s+Malazgirt\s+Kongre\w*)"
    r"|Cengiz\s+Han|Chinggis\s+Han|Gengis\s+Khan"
    r"|Ayd[ıi]no[ğg]lu|Umur\s+Bey"
    r"|K[öo]se\s+Da[ğg]|Yass[ıi]çemen|Miryokefalon|Manzikert|Seljuq"
    r"|Saltuklu(?!\s+mahall\w*)|Saltuk[ıi]lar|Ahlat[şs]ahlar|Efes\s+Antik|Ephèse|Ephesos|Efes\s+harabe"
    r"|Urartu\w*|S[üu]mela|Frigya|Frig\s+(?:Dönemi|Vadisi)|Ani\s+Ören|Ani\s+Harabeleri|Milet\s+Müze"   # FN v6
    r"|\bHitit\w*(?!\s+Üniversite\w*)"
    r"|Hattuşa\w*|Hattusa\w*"
    r"|\bEfes\b(?!\s*-\d)(?!\s+Tatbikat\w*)"
    r"|\bSümer(?:ler\w*|ce)\b"
    r"|\bZerzevan\w*"
    r"|\bArtuklu(?!\s+(?:Üniversite\w*|Kaymakam\w*|Belediye\w*|[İi]l[çc]e\w*|Müftül\w*|Kızılay\w*))"
    r"(?!\s+Şube\w*)"
    r"(?!\s*[/]?\s*(?:\w+\s+){0,5}(?:İlkokul|Ortaokul|Lise\w*|Okul\w*|Mesleki|\d+\.))"
    r"(?!/)"
    r"(?!['’](?:da|de|ya|ye)\b)"
    r"(?![^\n.]{0,50}(?:Kooperat\w*|Sağlıklı\s+Hayat\s+Merkez\w*|Çiçek\s+Bahçe|Millet\s+Bahçe|Müdür\w*|Kurs\w*|Başkan\w*|Kaymakam|Belediye|[İi]l[çc]e\w*|Okul\w*|Üniversite|Kızılay|Müftül\w*))"
    r"|\bArtuklu(?:lar|lı|li)\b"
    r"|\bTroya\b(?!\s+(?:Kültür\s+Merkez\w*|Eğitim\w*|Kampüs\w*|Operas\w*|Uluslararası\w*|Satranç\w*|Turnuva\w*))"
    r"(?!\s+etkinlikleri\b)(?![^\n.]{0,30}(?:Satranç|Turnuva|Yarış))"
    r"|\bKommagene\w*"
    r"|\bSide\b"
    r"|\bSille\b(?!\s+(?:Baraj|Tabiat|Okul\w*))(?!\s*[\x27’]ye\s+gitmi[şs]li[ğg]imiz\b)"
    r"|\bHurri(?:ler\w*|ce)\b"
    r"|\bNeolitik(?=\s+(?:dönem|çağ))|\bPaleolitik(?=\s+(?:dönem|çağ))|\bKalkolitik(?=\s+(?:dönem|çağ))"
    r"|\bTunç\s+Çağ\w*|\bDemir\s+Çağ\w*"
    r"|\bHellenistik(?=\s+(?:dönem|çağ|krallık|Yunan))|\bHelenistik(?=\s+(?:dönem|çağ|krallık|Yunan))"
    r"|\bLikya\b(?!\s+(?:İzci|Kulüb|Spor))|\bLikyal\w*"
    r"|\bLykia\b(?!\s+(?:İzci|Kulüb|Spor))"
    r"|G[öo]kt[üu]rk\s+Alfab\w*"
    r"|G[öo]kt[üu]rk\s+Kitabeler\w*"
    r"|Dan[ıi]şmend\s+Gaziler\w*|Melik\s+Dan[ıi]şmend"
    r"|Terken\s+Hatun"
    r"|\b(?:Mevlana|Mevlâna)(?:lar|lı|li|ların|nın|ni|nin)?\b(?!\s+(?:Mahalle\w*|Cadde\w*|Bulvar\w*|Sokak\w*|Meydan\w*|Cami\w*|Çarşı\w*|Kütüphan\w*|Kültür\s+Merkez\w*|Kültürev\w*|Eğitim\w*|Kampüs\w*|Kalkınma\s+Ajans\w*|Semt\s+Konağı|Konağı|Üniversite\w*|Okul\w*|Program\w*|İdris\b|Idris\b|Halit\b|adı\s+verilen\w*|Anadolu\s+Lise\w*))(?!\s*,\s*Mimar\s+Sinan\b)(?!\s+diyar\w*)(?![^\n.]{0,180}Kültürev\w*)"
    r"|\bMevlânâ(?:lar|lı|li|ların|nın|ni|nin)?\b(?!\s+(?:Mahalle\w*|Cadde\w*|Bulvar\w*|Sokak\w*|Meydan\w*|Cami\w*|Çarşı\w*|Kütüphan\w*|Kültür\s+Merkez\w*|Kültürev\w*|Eğitim\w*|Kampüs\w*|Kalkınma\s+Ajans\w*|Semt\s+Konağı|Konağı|Üniversite\w*|Okul\w*|Program\w*|İdris\b|Idris\b|Halit\b|adı\s+verilen\w*|Anadolu\s+Lise\w*))(?!\s*,\s*Mimar\s+Sinan\b)(?!\s+diyar\w*)(?![^\n.]{0,180}Kültürev\w*)"
    r"|\bHacı\s*Bektaş(?:lar|lı|li|ların|nın|ni|nin)?\b(?!\s*(?:oğlu|ilçe\w*|İlçe\w*)|\s+(?:Mahalle\w*|Cadde\w*|Bulvar\w*|Sokak\w*|Meydan\w*|Cami\w*|Çarşı\w*|Kütüphan\w*|Kültür\s+Merkez\w*|Kültürev\w*|Eğitim\w*|Kampüs\w*|Üniversite\w*|Okul\w*|Veli\s+Üniversite\w*))"
    r"|\bHierapolis\b"
    r"|\bAspendos\b(?=[^\n.]{0,140}(?:Antik|Tiyatro|Opera|Bale))"
    r"|\bHarran\b(?!\s+(?:Üniversite\w*|Belediye\w*|GAP\b|Teknoloji\w*))(?=[^\n.]{0,180}(?:UNESCO|tarihi|kadim|antik|ören|bilim\s+merkezi|İlk\s+Üniversite|arkeo|kazı))"
    r"|(?:UNESCO|İslamiyet\s+öncesinden)[^.\n]{0,180}Harran"
    r"|\bZeugma\b(?![^\n.]{0,100}(?:TEKNOFEST|araç|takım|yarış|spor))"
    r"|\bRumkale\b(?=[^\n.]{0,160}(?:Antik|Roma|Tarihi|Su\s+Sporları))|Tarihi\s+Rumkale"
    r"|\bAkdamar\b(?=[^\n.]{0,140}Kilise)"
    r"|\bSangarios\b"
    r"|Doğu\s+Roma\s+İmparatoru[^.\n]{0,120}Ayasofya|Justinianus[^.\n]{0,120}Ayasofya"
    r"|\bAlahan\s+Manastır\w*"
    r"|\bDeyrulzafaran\s+Manastır\w*"
    r"|\bErken\s+Hristiyanlık\s+dönem\w*"
    r"|\b916\s+yıl\s+kilise\b"
    r"|\bDiyarbakır\s+Surları\b"
    r"|\bSualtı\s+Kültür\s+Mirası\b(?=[\s\S]{0,500}(?:batık|amfora|gemi))"
    r"|\bantik\s+dönem\w*(?=[^\n.]{0,180}(?:kalıntı|sit|kaz[ıi]|taş\s+ocağı|çiftlik|kültür\s+varlığı))"
    r"|\bRoma\s+dönem\w*(?=[^\n.]{0,200}(?:hamam|kale|kilise|manastır|antik|arkeolog|kaz[ıi]|şehir))"
    r")"
),
    'fr': (
        r"(empire romain|rome antique|seldjoukide\w*|byzanc\w*|huns?\b"
        r"|g[öo]kt[üu]rk|oghouz|beylicat|beylik|karakhanide|ghaznavide"
        r"|ayyoubide|sultanat de roum|danichmend|ou[ïi]ghour|khazar"
        r"|p[éè]tch[én]n[èe]gue|kip[çc]ak|coumans|ilkhanat\w*"
        r"|tamerlan|timur lenk|alp arslan|toghril|melikşah"
        r"|nizam al-mulk|manzikert|malazgirt|bataille d'ankara|(?<!\d)1071(?!\d))"
    ),
    'en': (
        r"(roman empire|ancient rome|seljuk\w*|byzantin\w*|byzantium|huns?\b"
        r"|g[öo]kt[üu]rk|gokturk|oghuz|beylik\w*|mongol\w*|karakhanid\w*"
        r"|ghaznavid\w*|ayyubid\w*|sultanate of rum|uyghur|khazar"
        r"|pecheneg\w*|kipchak|cuman\w*|ilkhanate"
        r"|tamerlane|timur lenk|emir timur|alp arslan|tughril"
        r"|malik[- ]shah|nizam al-mulk|manzikert|malazgirt"
        r"|battle of ankara|(?<!\d)1071(?!\d))"
    ),
}



# --- OTTOMAN
SULTANS_CTX_TR_OTTO = (
    r"(?<!\w)" + SULTANS_CTX_TR + r"(?![^\n.]{0,140}(?:Köpr\w*|Havaliman\w*|Hastane\w*|Meydan\w*|Üniversite\w*|İlkokul\w*|Ortaokul\w*|Lise\w*|Okul\w*|Platform\w*|Köşger|Kıran|Gençlik\s+Kamp\w*))(?![^\n.]{0,160}(?:Meydan\w*|heykel\w*)[^\n.]{0,240}(?:sergi\w*|fotoğraf\w*|15\s+Temmuz|FETÖ|darbe))(?![^\n.]{0,240}(?:Otoyol|otoyol|trafiğe|kapatıl\w*))(?![^\n.]{0,200}(?:Çocuk-Cami|Buluşma|buluşma))"
)
SULTANS_CTX_EN_OTTO = (
    r"(?<!\w)" + SULTANS_CTX_EN + r"(?![^\n.]{0,140}(?:Bridge|University|School|Hospital|Airport|Platform|Square))"
)

OTTO_V16_ADDS = (
        r"|\b(?:Osman\s+Gazi(?=\s+olmak\s+üzere)|Osman\s+Gazi[\'’]in\s+temelini\b|"
        r"Vahdettin\s+Köşkü\w*(?![\s\S]{0,350}(?:15\s+Temmuz|FETÖ|darbe\s+(?:girişimi|teşebbüsü)))(?![^\n.]{0,200}(?:Atatürk\s+Kültür\s+Merkezi|\bAKM\b|Taksim\s+Cami))|Vahdeddin\s+Köşkü\w*(?![\s\S]{0,350}(?:15\s+Temmuz|FETÖ|darbe\s+(?:girişimi|teşebbüsü)))|"
        r"Çanakkale\s+(?:Deniz\s+Zafer\w*|Zafer\w*|Kara\s+Muharebe\w*|Kara\s+Sava[şs]\w*|Destan\w*|şehitlik\w*)(?![^\n.]{0,120}(?:15\s+Temmuz|FETÖ|darbe\s+(?:girişimi|teşebbüsü)))|"
        r"Preveze\s+Deniz\s+(?:Zafer\w*|Sava[şs]\w*)|Preveze[\'’]ye\b|"
        r"Sarıkamış\s+felaket\w*|Barbaros\s+Hayrettinlerin\b|"
        r"Barbaroslara\b(?=[^\n.]{0,120}(?:tarih|deniz|Akdeniz|destan))|"
        r"Yeniçeri\w*(?=[^\n.]{0,120}(?:Mehter|kıyafet|börk|16\s+Türk|biliyoruz|tanırız))(?![\s\S]{0,350}(?:15\s+Temmuz|FETÖ|darbe\s+(?:girişimi|teşebbüsü)))|"
        r"Mehter[^\n.]{0,200}\bYeniçeri\w*(?![\s\S]{0,350}(?:15\s+Temmuz|FETÖ|darbe\s+(?:girişimi|teşebbüsü)))|Fatih\s+Cami\w*(?![\s\S]{0,350}(?:15\s+Temmuz|FETÖ|darbe\s+(?:girişimi|teşebbüsü)))|"
        r"Eyüp\s+Sultan(?=\s+(?:Cami\w*|Mezarl[ıi](?:k|ğ)\w*|Hazretleri))|"
        r"Sultan\s+Ahmet\s+(?:Cami\w*|Türbe\w*|Külliye\w*|Saray\w*)(?![\s\S]{0,350}(?:15\s+Temmuz|FETÖ|darbe\s+(?:girişimi|teşebbüsü)))|"
        r"Yavuz\s+(?:Sultan\s+)?Selim\s+Cami\w*(?![\s\S]{0,350}(?:15\s+Temmuz|FETÖ|darbe\s+(?:girişimi|teşebbüsü)))(?![^\n.]{0,200}(?:Çocuk-Cami|Buluşma|buluşma))|"
        r"Mimar\s+Sinan(?:ı|['’](?:ın|in|nin|nın|ı|i|a|e|den|de|ten))\b(?=[^\n.]{0,160}(?:Cezeri|Harizm|İbni\s+Sina|Ali\s+Kuşçu|Hezarfen|Katip\s+Çelebi))|"
        r"İstanbul['’]un\s+feth\w*(?=[^\n.]{0,180}(?:Malazgirt|Çanakkale|Mill[îi]\s+Mücadele|Milli\s+Mücadele))|"
        r"Devlet-i\s+Osmaniye\w*|Köprülüler\b(?=[^\n.]{0,160}(?:basım|eser|kitap|tarih|Osman|Devlet|Cami|Saray|vezir|sadrazam))|Cihad\s+Emr-i\s+Haktır|"
        r"(?<!namazını )Selimiye\s+Cami\w*|Edirne\s+Selimiye\b(?![^\n.]{0,160}(?:Meydan\w*|heykel\w*)[^\n.]{0,240}(?:sergi\w*|fotoğraf\w*|15\s+Temmuz|FETÖ|darbe))|"
        r"Süleymaniye\s+Cami\w*|Süleymaniye[\'’](?:yi|lere)\b|Süleymaniyelere\b|"
        r"Sultanahmet(?=\s+(?:Cami\w*|Meydan\w*))(?!\s+Meydan[\w’']*\s+(?:gibi|neyse))(?![^\n.]{0,80}Cami\w*\s+(?:veya|ve)\s+diğer\s+camileri)|"
        r"Dolmabah[çc]e\s+Saray[ıi]\w*(?![^\n.]{0,100}(?:Filyos|Osman\s+Gazi|Yüzer|platform))|"
        r"Çırağan\s+Saray[ıi]\w*|Beylerbeyi\s+Saray[ıi]\w*(?![\s\S]{0,350}(?:15\s+Temmuz|FETÖ|darbe\s+(?:girişimi|teşebbüsü)))|Vaniköy\s+Cami\w*|"
        r"Rami\s+(?:Kışlası|Kütüphanesi)\w*(?![\s\S]{0,350}(?:15\s+Temmuz|FETÖ|darbe\s+(?:girişimi|teşebbüsü)))|Kurşunlu\s+Cami\w*|Mercan\s+Yeni\s+Cami\w*|"
        r"Zağanos\s+Paşa\s+Cami\w*|Valide\s+Sultan\s+Cami\w*|Piyale\s+Paşa\s+Cami\w*|"
        r"İsfendiyar\s+Bey\s+Cami\w*|Taşkın\s+Paşa\s+Cami\w*|Gazi\s+Hüsrev\s+Bey\s+Cami\w*(?![\s\S]{0,350}(?:15\s+Temmuz|FETÖ|darbe\s+(?:girişimi|teşebbüsü)))|"
        r"Murat\s+Paşa\s+Cami\w*(?![\s\S]{0,350}(?:15\s+Temmuz|FETÖ|darbe\s+(?:girişimi|teşebbüsü)))|Sultan\s+Fatih\w*(?!\s+(?:Ortaokul|İlkokul|Lise|Üniversite|Hastane|Köprü))(?![^\n.]{0,80}rüyasını)|"
        r"Murat\s+Hüdavendigar\w*|4\.\s+Murat(?:[\'’]\w+)?\b|"
        r"Söğüt[\'’](?:te|da)\s+Osman\s+Bey\w*|"
        r"Sultan\s+(?:2\.\s+)?Abd[üu]lhamit(?:[\'’]\w+)?\b|Abd[üu]lhamit\s+Han\b(?!\s+Sondaj)(?!\s+(?:Ortaokul|İlkokul|Lise|Gelişim\s+Merkez))(?![^\n]{0,120}(?:sondaj|gemi))|"
        r"Fatih[\'’](?:in|nin|nın|i|a|e|den|de|ten)\b(?=[^\n.]{0,120}(?:\bemanet\w*|\basker\w*|\bİstanbul[\'’]un\b|\bSina\b|\bBağdat\b|\bMalazgirt\b|\bArtvin\b|\bTrabzon\b|\bfeth\w*|\bsurlar\b))(?![^\n.]{0,120}(?:sondaj|gemi|gemimiz|gemisine|sismik|İstanbul[\'’]un\s+fethinde\s+olduğu\s+gibi))|"
        r"Yavuz[\'’](?:in|nin|nın|i|a|e|den|de|ten)\b(?=[^\n.]{0,120}(?:\bemanet\w*|\basker\w*|\bİstanbul[\'’]un\b|\bSina\b|\bBağdat\b|\bMalazgirt\b|\bArtvin\b|\bTrabzon\b|\bfeth\w*|\bsurlar\b))(?![^\n.]{0,120}(?:sondaj|gemi|gemimiz|gemisine|sismik))|"
        r"(?<!Sondaj gemimizin açtığı, )Kanuni[\'’](?:in|nin|nın|i|a|e|den|de|ten)\b(?![^\n.]{0,120}(?:sondaj|gemi|gemimiz|gemisine|sismik))|"
        r"Ayasofya\b(?=[^\n.]{0,180}(?:Cami\w*|ibadete\s+açıl|müzeye\s+çevril|camiye\s+çevril|Danıştay|müderris|Ali\s+Kuşçu))(?![^\n.]{0,180}(?:kara\s+kalem|tablo\s+takdim))(?![^\n.]{0,180}(?:12\s+Havar|Kümbet\s+Cami|Justinianus|eşdeğer))(?![\s\S]{0,350}(?:15\s+Temmuz|FETÖ|darbe\s+(?:girişimi|teşebbüsü)))"
        r")"
)

OTTO_V17_ADDS = (
        r"|Kut[\w'’]*\s+Amare\b"
        r"|Trablusgarp\b(?![^\n]{0,180}(?:Libya|hükümet|darbe))"
        r"|Mercidabık\s+Seferi\b"
        r"|Merzifonlu\s+Kara\s+Mustafa\b"
        r"|Viyana\s+kuşatma\w*\b"
        r"|Balkan\s+Sava[şs]\w*\b"
        r"|93\s+Harbi\b"
        r"|Çelebi\s+Mehmetler\w*\b"
        r"|Çanakkale\s+Sava[şs][ıi]\b"
        r"|Niğbolu(?:['’](?:da|de|den|ye)\b|\s+(?:Sava[şs][ıi]\w*|Zafer\w*|Fethi\w*))"
        r"|Ayasofya\b(?![^\n.]{0,180}(?:12\s+Havar|Kümbet\s+Cami|Justinianus|eşdeğer))(?=[^\n.]{0,240}(?:kapıların\w*\s+(?:hamd\s+olsun\s+)?açtı|restorasyon|güçlendirme|galeriler?\b|keşfedildi|zincirler\w*\s+kırıl|yeniden\s+ibadete\s+aç))"
)



OTTO_V19_ADDS = (
        r"|Barbaros\s+Hayrettin\b(?![^\n.]{0,140}(?:gemi|sondaj|sismik|denizaltı|tersane))(?![’']i\b[\s\S]{0,180}(?:gemi|sondaj|sismik|denizaltı|tersane|havuz))"
        r"|Piri\s+Reis\b(?!\s+(?:Ortaokul|İlkokul|Lise|Üniversite|Okul|Kültür\s+Merkez|Kültür|gemi|sondaj|sismik|drone))(?![’']i\b[\s\S]{0,180}(?:denizaltı|gemi|sondaj|sismik|tersane|havuz))"
        r"|Mohaç\b"
        r"|Çanakkale\s+Muharebe\w*\b"
        r"|Enderun\s+Mektep\w*\b"
        r"|Şehzade\s+Korkut\s+Cami\w*\b"
        r"|Sultan\s+S[üu]leyman\s+Cami\w*\b(?!\s+(?:Ortaokul|İlkokul|Lise|Üniversite|Hastane|Kültür\s+Merkez))"
        r"|Sultan\s+(?:II\.?|2\.)\s+Bayez[ıi]d\b"
        r"|Sultan\s+(?:II\.?|2\.)\s+Abd[üu]lham[ıi]t\b"
)



OTTO_V20_ADDS = (
    r"|Sultan\s+Fatih['’]in\s+rüyasını\b"
    r"|Fatih['’]in\s+İstanbul['’]un\s+fethinde\b"
    r"|İstanbul['’]un\s+fethiyle\s+zulüm\b"
    r"|İstanbul['’]un\s+fethi\s+olan\s+1453\b"
    r"|ecdadım\s+Fatih\b"
    r"|Topkap[ıi]['’]ya\b(?=[^\n.]{0,160}(?:sur|bostan))"
    r"|Kurşunlu\s+Külliyesi\b(?=[\s\S]{0,400}(?:restorasyon|ata\s+yadigarı))"
    r"|Ayasofya['’](?:dan|den)\s+başört\w*"
    r"|Ayasofya['’](?:da|de)\s+olduğu\s+gibi"
    r"|Feth-i\s+Mübin['’]in\s+şehri\s+İstanbul\b"
)


OTTO_V22_ADDS = (
    r"|\bMehter\w*\b"
    r"|\bİsmail\s+Gasp[ıi]ral[ıi]\w*\b"
    r"|\bOruç\s+Reis['’](?:in|nin|nın|i|a|e|den|de|ten)\b(?=[^\n.]{0,180}(?:Cezayir|1518|mücadele|savun))"
    r"|\bSelimiye\s+Hamam\w*\b"
    r"|\bBursa(?:['’]\w+)?\s+feth\w*\b"
    r"|\bTrabzon(?:['’]\w+)?\s+feth\w*\b"
    r"|\bİbni\s+Neccar\s+Cami\w*\b"
    r"|\bEvliya\s+Çelebi['’]?\w*\s*,?\s*['‘]dünyanın\s+gözbebeği\b"
    r"|\bHezarfen\s+Ahmet\s+Çelebi\b(?!\s+(?:Ortaokul|İlkokul|Lise|Üniversite|Okul))"
    r"|\bAli\s+Kuşçu\b(?!\s+(?:Özel|Ortaokul|İlkokul|Lise|Üniversite|Okul))"
)


OTTO_V23_ADDS = (
    r"|\bPanorama\s+1326\s+Bursa\s+Fetih\s+Müze\w*"
    r"|\bMelik\s+Sunullah\s+Cami\w*"
    r"|\bŞakir\s+Paşa\s+Cami\w*"
    r"|\bMirliva\s+Ahmet\s+Bey\s+Cami\w*"
    r"|\bSilahtar\s+Mustafa\s+Paşa\s+Kervan[sz]e?arayı\w*(?![^\n.]{0,200}(?:giydir|yardım|kıyafet|kırtasiye))"
    r"|\bBeykoz\s+Cam\s+ve\s+Billur\s+Müze\w*"
    r"|\bEvliya\s+Çelebi\b(?!\s+(?:Üniversite|Okul|İlkokul|Ortaokul|Lise|Teknik|Mesleki|Kültür\s+Merkez|Yerleşke\w*))"
    r"|\bGazi\s+Hüsrev\s+Bey\s+Cami\w*(?=[^\n.]{0,180}(?:tarihî|dua\s+programı))"
    r"|\bDuraklı\s+Cami\w*"
    r"|\b(?:Mostar\s+)?Karagöz\s+Bey\s+Medrese\w*"
    r"|\bHabib[-\s]+i\s+Neccar\s+Cami\w*"
    r"|\bKahramanmaraş\s+Kapalı\s+Çarşı\w*"
    r"|\bTarihi\s+Kapalı\s+Çarşı\w*(?=[^\n.]{0,160}(?:cephe|yenileme|restorasyon))"
    r"|\bMüderris\s+İbrahim\s+Efendi\s+Cami\w*"
    r"|\bDedeşen\s+Köyü\s+Cami\w*"
    r"|\bÇıldır\s+Merkez\s+Cami\w*"
    r"|\bAnadolu\s+Üniversite\w*\s+Cumhuriyet\s+Tarihi\s+Müze\w*"
    r"|\bRam\s+Kale\w*"
    r"|\bMeydan\s+Medrese\w*"
    r"|\bMelik\s+Esat\s+Cami\w*"
    r"|\bDemir\s+Kilise\w*"
    r"|\bŞekerli\s+Cami\w*"
    r"|\bOrhan\s+Gazi(?:ler|lar)(?:['’]\w+)?\b"
    r"|\bGazi\s+Süleyman\s+Paşa\b"
    r"|\bAkça\s+Koca\b"
    r"|\b(?:Sevakin|Harar|Trablus)\b(?=[^\n.]{0,400}(?:ata\s+yadig[âa]r[ıi]\s+cami\w*|medrese\w*))"
    r"|\bYıldırım\s+Belediyesi\b(?=[^\n.]{0,400}Ermeni\s+Kilise\w*)"
    r"|\bErmeni\s+Kilise\w*(?=[^\n.]{0,400}Cumhuriyet\w*['’]\w*\s+ilanından\s+önce)"
)


OTTO_V24_ADDS = (
    r"|\bEkrem\s+İspir\s+Konağı\b"
    r"|\bSokullu\s+Mehmet\s+Paşa\s+Külliye\w*"
    r"|\bDulkadiroğulları\s+Konakları\b|\bDulkadiroğlu\s+Konağı\b"
    r"|\b(?:Itr[iî](?!\s+Güzel\s+Sanatlar\s+Lise\w*)|İsmail\s+Dede\s+Efendi|Abd[üu]lkadir\s+Merag[ıi]|Dimitri(?:us|ie)?\s+Cantemir|Nas[ıi]r\s+Abd[üu]l[bc][aá]k[ıi]\s+Dede)\b(?=[^\n.]{0,220}(?:bestek|Mevlevi|musiki|musik|neyzen|hanende|el\s+yazması|kültür))"
    r"|\bSinop\s+(?:Tarihi\s+)?Cezaevi\w*(?=[^\n.]{0,240}(?:restor|müz|ziyaret|1887|hapishane))"
    r"|\bSanta\s+Harabeleri\b"
    r"|\bBuharalı\s+Şeyh\s+Şakir\s+Efendi\b(?=[\s\S]{0,500}(?:türbe|restorasyon))"
    r"|\bGüzelyurt\b(?=[^\n.]{0,240}(?:taş\s+ev|1843|2\s+asırlık|200\s+yıldır))"
    r"|\bÇivitçioğlu\s+Medrese\w*"
    r"|\bBuğday\s+Pazarı\s+Medrese\w*"
    r"|\bSulu\s+Han\b(?=[^\n.]{0,240}(?:Tokat|kültür\s+sanat|restorasyon))"
    r"|\b(?:300\s+yıllık|3\s+asırlık)[^\n.]{0,160}Zeytin\s+ve\s+Zeytinyağı\s+Müzesi\w*"
    r"|\bMahmudiye\s+Kışlası\b"
    r"|\b16[\w’'.]*\s+yüzyıldan\s+kalma\s+(?:halı|kilim|el\s+yazması|saat|şamdan)"
)


OTTO_V26_ADDS = (
    r"|\bÇanakkale\s+Sava[şs][ıi]\w*\b"
    r"|\bÇanakkale\s+şehitli\w*\b"
    r"|\bÇanakkale\s+geçilm[ei]\w*\b"
    r"|\bÇanakkale['’]deki\s+gibi\b"
    r"|\bÇanakkale['’]de,\s*Dumlupınar\b"
    r"|\bÇanakkale['’]de\s+de\s+öğrettik\b"
    r"|\bÇanakkale[\s\S]{0,500}Şehitler\s+Abidesi\b"
    r"|\bŞehitler\s+Abidesi\b[\s\S]{0,500}Çanakkale"
    r"|\bÇanakkale\s+ruhunu\b"
    r"|\bÇanakkale['’]nin\s+tarih[iî]\s+ve\s+manevi\s+atmosfer\w*"
    r"|\bAyasofya['’](?:yı|u)\s+aç\w*\b"
    r"|\bgezen\s+Topkap[ıi]\s+sergi\w*"
    r"|\bBaşçarşı\s+Cami\w*"
    r"|\bDamgacı(?:\s+\(Hacı\s+Musa\))?\s+Cami\w*"
    r"|\bBalıklı\s+Tekkesi\b"
    r"|\bEnver\s+Paşa\b"
    r"|\bMehmet\s+Akif\s+Ersoy\b(?=[\s\S]{0,500}(?:1873|medrese))"
    r"|\bKarameşe\s+Cami\w*"
    r"|\bHaydarpaşa\s+Garı\b(?=[\s\S]{0,500}(?:1908|restorasyon|müze|kütüphane))"
    r"|\bSultan\s+(?:2\.|II\.?)\s+Mahm[uo][dt]\b"
    r"|\bAlipaşa\s+Oyuncak\s+Kütüphane\w*"
    r"|\bErges\s+Konağı\b|\bFeyzullah\s+Efendi\s+Konağı\b"
    r"|\b1721[\s\S]{0,160}Ulu\s+Cami\w*"
)


OTTO_V27_ADDS = (
    r"|\bÇanakkale['’](?:de|da)\s+ve\s+(?:Mill[îi]\s+)?Mücadele\w*\b"
    r"|\byakın\s+tarihin\s+en\s+büyük\s+zafer\w*(?=[\s\S]{0,160}1915\s+Çanakkale\s+Köprüsü)"
    r"|\bÇanakkale\s+ve\s+İstiklal\s+sava[şs]\w*\b"
    r"|\bÇanakkale\s+Zaferi(?=\s*,\s*15\s+Temmuz\s+Demokrasi)"
    r"|\bÇanakkale['’](?:de|da)\s+bizi\s+tan[ıi]d[ıi]larsa\b"
    r"|\bÇanakkale\s+de\s+esas\s+i?tibarıyla\b"
    r"|\bÇanakkale['’](?:ye|ya)\s+ve\s+(?:milli|mill[îi])\s+mücadele\w*\b"
    r"|\bHalil\s+Rıfat\s+Paşa\b(?=[\s\S]{0,160}(?:1884|valilik|müze|restor))"
    r"|\bTaşhan\b(?=[\s\S]{0,600}18\.\s*yüzyıl)"
    r"|\bÇeşnigir\s+Cami\w*\b(?=[\s\S]{0,500}(?:Manisa|1400))"
    r"|\bSungurlu\b(?=[\s\S]{0,800}Saat\s+Kulesi)(?=[\s\S]{0,800}1891)"
    r"|\bMersin\b(?=[\s\S]{0,400}1865[\s\S]{0,200}deniz\s+feneri)"
)


OTTO_V28_ADDS = (
    r"|\bKırşehir\b(?=[\s\S]{0,200}150\s+yıllık[\s\S]{0,200}değirmen)"
    r"|\bPir\s+Ali\s+Baba\b(?=[\s\S]{0,300}(?:1500|Erzurum|Hatim))|\b1001\s+Hatim\b|\bBinbir\s+Hatim\b"
    r"|\bKahraman\s+Sağra\s+Konağı\b(?=[\s\S]{0,300}(?:Fındık|müze|restor))"
    r"|\b1838\s+yılına\s+ait\s+zil\b"
    r"|\bÇanakkale['’]de\s+olduğu\s+gibi\b(?=[\s\S]{0,200}Malazgirt)"
    r"|\bGüpgüpoğlu\s+Konağı\b(?=[\s\S]{0,500}(?:Etnografya|restor))"
    r"|\bÇanakkale\s+seramiği\b(?=[\s\S]{0,300}(?:İznik\s+çinisi|kazaziye|kemençe))"
    r"|\bOsmanlı\s+macunu\b(?=[\s\S]{0,300}Çanakkale\s+Türküsü)"
    r"|\bÇanakkale\s+Şehitlerine\b(?=[\s\S]{0,300}Bandırma\s+Vapuru)"
    r"|\bÇanakkale\s+Köprüsü\b(?=[\s\S]{0,200}Ayasofya['’]sıyla)"
    r"|\bÇanakkale['’](?:nin|nın)\s+tarihi,\s+turistik\s+ve\s+doğal\s+güzelliklerini\b"
)


OTTO_V29_ADDS = (
    r"|\bŞıh\s+Şahabettin\s+Cami\w*\b(?=[\s\S]{0,500}(?:restor|Hüyük|Tolca))"
    r"|\bBeyaz[ıi]d\s+Cami\w*\s+Hünkar\s+Kasrı\b(?=[\s\S]{0,500}(?:restor|yangın))"
    r"|\bOsmaneli\b(?=[\s\S]{0,500}tarihi\s+konak\w*[\s\S]{0,500}restor)"
)


OTTO_V30_ADDS = (
    r"|\bOsman\s+Gazi\b(?=\s+ve\s+Orhan\s+Gazi\b[\s\S]{0,120}türbe)"
    r"|\bSarıhacılar\b(?=[\s\S]{0,500}düğmeli\s+ev\w*[\s\S]{0,500}(?:300-400|restor))"
    r"|\bKüçük\s+Minare\s+Cami\w*\b(?=[\s\S]{0,500}(?:Zile|500\s+yıl|restor))"
    r"|\bSeferşah\s+Tarihi\s+Hamam\w*(?=[\s\S]{0,200}Kent\s+Müzesi)"
)


OTTO_V31_ADDS = (
    r"|\bÇanakkale['’]deki\s+şehitli\w*(?=[\s\S]{0,200}ziyaret)"
    r"|\bAltınordu\b(?=[\s\S]{0,500}Ulu\s+Cami\w*[\s\S]{0,500}(?:kütüphane|dönüşt))"
    r"|\bHoşçalar\b(?=[\s\S]{0,400}200\s+yıl[\s\S]{0,400}değirmen)"
)


REGEX_OTTO = {
    'tr': (
        r"((?<!Nurullah\s)(?<!aktaran\s)Osmanl[ıi](?!\s+tuğrası\s+bulunan\s+tablo\w*[^.]{0,120}hediye)(?!['’](?:in|ın|nın)\s+kendi\s+stadı)(?!\s+tokad\w*)(?!\s+tokatına\b)(?!\s+İmparatorlu[ğg]u\'?nu\s+yeni[dn]\w*)(?!cılık\b)(?!\s*,\s*şunları\b)(?!\s+(?:Aile\s+Yaşam\s+Merkez|macun|Park|köy))|Osman Gazi(?!\s*K[öo]pr[üu])(?![^\n.]{0,140}(?:Köpr\w*|Yüzer\s+Üretim\s+Platformu|Yüzer\s+platformu|Platform\w*|platform\w*|mürettebat|liman|Liman|Karadeniz|Sakarya|Gaz|gaz|yüzen|enerji|fabrika|personel|istemezük|Filyos|Zonguldak|görev\s+yeri|uğurlan|uğurlama))|Orhan Gazi\b(?!\s+K[öo]pr[üu])(?!\s+Camis\w*\s+önünde)(?!\s+türbeleri['’]?\w*\s+yanındaki)"
        r"|Fatih Sultan Mehmet(?!\s*K[öo]pr[üu])(?![^\n.]{0,140}(?:Köpr\w*|Havaliman\w*|Hastane\w*|Meydan\w*|Üniversite\w*|İlkokul\w*|Ortaokul\w*|Lise\w*|Okul\w*|Platform\w*|Gençlik\s+Kamp\w*))(?![^\n.]{0,160}(?:Meydan\w*|heykel\w*)[^\n.]{0,240}(?:sergi\w*|fotoğraf\w*|15\s+Temmuz|FETÖ|darbe))"           # PAS le pont
        r"|Yavuz (?:Sultan )?Selim(?!\s+(?:Kapancı|Karabayır|Turgut|Özdin)\b)(?!\s+Akkoç\b)(?!\s*K[öo]pr[üu])(?![^\n.]{0,140}(?:Köpr\w*|Havaliman\w*|Hastane\w*|Meydan\w*|Köşger|Kıran|Üniversite\w*|Okul\w*|Platform\w*|sondaj|gemi|sismik))(?![^\n.]{0,240}(?:Otoyol|otoyol|trafiğe|kapatıl\w*))(?![^\n.]{0,200}(?:Çocuk-Cami|Buluşma|buluşma))"       # PAS le pont
        r"|Kanuni Sultan S[üu]leyman(?!\s+(?:Anadolu\s+)?(?:Lise\w*|Ortaokul\w*|İlkokul\w*|Üniversite\w*|Hastane\w*|Kültür\s+Merkez\w*))|Kanunî"
        r"|Yıldırım Bayez[ıi]t|[Çç]elebi Mehmed"
        r"|Beyaz[ıi]t Camii|II\.?\s*Beyaz[ıi]t"
        r"|Abd[üu]lhamid(?!\s+(?:Muhammed\s+)?(?:el-)?Dibeybe\b)(?!\s+Han\s+Sondaj\b)(?!\s+Han\b[^\n]{0,120}(?:sondaj|gemi|Ortaokul|İlkokul|Lise|Gelişim\s+Merkez))(?!\s+(?:Gül|Bilgen)\b)(?!\s+Han\s+(?:Cami\w*(?:['’](?:de|da))?\s+(?:için|inşa|yapılacak|çalışmalar|benim\s+ilk|ülkemizde)|adına\s+yakışır))"         # PAS le PM libyen / le navire
        r"|Abdulhamid(?!\s+(?:Muhammed\s+)?(?:el-)?Dibeybe\b)(?!\s+Han\s+Sondaj\b)(?!\s+Han\b[^\n]{0,120}(?:sondaj|gemi|Ortaokul|İlkokul|Lise|Gelişim\s+Merkez))(?!\s+(?:Gül|Bilgen)\b)(?!\s+Han\s+(?:Cami\w*(?:['’](?:de|da))?\s+(?:için|inşa|yapılacak|çalışmalar|benim\s+ilk|ülkemizde)|adına\s+yakışır))"
        r"|Abd[üu]lmecid(?! Tebbun)|Abdulmecid(?! Tebbun)"   # PAS le président algérien
        r"|(?<!bin )(?<!Prens )(?<!Dr. )(?<!Kral )Abd[üu]laziz(?!\s+(?:bin|Al\s+Saud|el-Suud|El\s+Suud|Kamilov|Sager|Alageel|Al-Khulaifi|Dino|Salman|Selman|Uluslararası|Bakan|Aydın|Yatkı|Yeniyol|İlhicri)\b)"
        r"|Vahdettin(?!\s+(?-i:[A-ZÇĞİÖŞÜ])\w*)"           # PAS "Vahdettin Özkan" (prénom)
        r"|Vahdeddin(?!\s+(?-i:[A-ZÇĞİÖŞÜ])\w*)"
        r"|Mehmed Reşad"
        r"|[Çç]anakkale Sava[şs]lar(?![ıi]?\s+Gelibolu)(?![ıi]?\s+ve\s+Gelibolu\s+Tarihi\s+Alan)[ıi]?"   # 1915 ; PAS l'institution "Alan Başkanlığı"
        r"|Preveze\s+Deniz\s+Zaferi\w*"                       # bataille de Prévéza, 1538
        r"|Barbaros\s+Hayreddin"                                # Kaptan-ı Derya Barberousse
        r"|İstanbul['’]un\s+(?:fethi\w*|kuşatma\w*)(?![^\n.]{0,120}(?:zulüm|r[öo]van[şs]|15\s+Temmuz|darbe|FETÖ|olduğu\s+gibi))|(?<!Zulüm )(?<!gönüllerin fethi )(?<![\w])1453(?![\w])(?!\s*['’]te\s+ba[şs]lad[ıi]\w*)(?!\s*['’](?:tün|ün|un|ın|in)\s+r[öo]van[şs][ıi]\w*)(?![^\n]{0,80}(?:konut|metrekarelik))"
        r"|Topkap[ıi]\s+Saray[ıi]?\w*(?![\s\S]{0,200}(?:en\s+çok\s+ziyaret\s+edilen|üçüncü\s+müze))"                          # palais ottoman
        r"|Sar[ıi]kam[ıi][şs]\s+(?:[Şş]ehit\w*|Harek\w*)"       # v10 : campagne de Sarıkamış (1914-15) et ses commémorations ; PAS la ville/route
        r"|dev[şs]irme(?=\s+(?:sistem\w*|usul\w*|ocağı|asker\w*|çocuk\w*|kanun\w*|yöntem\w*|toplama\w*))|(?<!\w)mimar\s+sinan(?!\w)(?!['’]?\s+ismi\s+verilen\s+Tasarım\s+ve\s+Beceri\s+Atölye\w*)(?!\s+(?:Üniversite|Hastane|Merkez|Okul|Ortaokul|İlkokul|Lise|Mesleki|Gençlik\s+Merkez|Güzel\s+Sanatlar\s+Üniversite|Müze|Kültür|Sanat|Mimarlık|Ofis|Şirket|Organize\s+Sanayi|Kongre\s+Merkezi|Köprüsü|Mahalle|Kavşağı))(?![^\n]{0,160}Bilgi\s+Ev\w*)(?![^\n.]{0,100}(?:Gülabibey|Karakeçili|Milönü|Bahabey|Mevlana\s+mahalle|Ferhatpaşa|Kayışdağı|İnönü|İçerenköy|Çamaşırcı|Mustafa Kemal|Aşık Veysel|Yeni Çamlıca))|(?<!\w)K[öo]pr[üu]l[üu](?!\w)(?=\s+(?:Mehmed|Mehmet|Ahmed|Ahmet|Ali|Muslih|Faz[ıi]l|S[üu]leyman|Saleh|Salih|[Öo]mer|H[üu]seyin|Paşa|Vezir|Sadrazam|Cami\w*|Külliye\w*|Saray\w*|Çeşme\w*|Hamam\w*|Medrese\w*|Türbe\w*|aile\w*|hanedan\w*|dönemi\w*|devri\w*)\b)"
        r"|" + SULTANS_CTX_TR_OTTO + OTTO_V16_ADDS + OTTO_V17_ADDS + OTTO_V19_ADDS + OTTO_V20_ADDS + OTTO_V22_ADDS + OTTO_V23_ADDS + OTTO_V24_ADDS + OTTO_V26_ADDS + OTTO_V27_ADDS + OTTO_V28_ADDS + OTTO_V29_ADDS + OTTO_V30_ADDS + OTTO_V31_ADDS + ")"
    ),
    'fr': (
        r"(ottoman\w*|osmanli\w*|janissaire\w*"
        r"|soliman (?:le )?magnifique|mahomet ii|mehmed ii|bayezid|bajazet"
        r"|bayazet|yavuz|abd[üu]lhamid|abdul hamid|abd[üu]laziz"
        r"|abd[üu]lmecid|mahmoud ii|vahdettin"
        r"|" + SULTANS_CTX_FR + ")"
        r"|k[öo]pr[üu]l[üu]|devşirme|mimar sinan"
        r"|conquête (?:de )?constantinople|(?<![\w])1453(?![\w])"
    ),
    'en': (
        r"(ottoman\w*|janissar\w*|suleiman the magnificent|suleyman the lawgiver"
        r"|sultan suleiman|mehmed the conqueror|mehmed ii|bayezid|beyazit"
        r"|bajazet|selim the grim|yavuz(?!\s+Sultan\s+Selim\s+Bridge)|abdulhamid|abdul hamid|abd[üu]lmecid"
        r"|abdulmecid|abdulaziz|vahdettin"
        r"|" + SULTANS_CTX_EN_OTTO + ")"
        r"|conquest of (?:constantinople|istanbul)|fall of constantinople"
        r"|devshirme|mimar sinan|koprulu|(?<![\w])1453(?![\w])"
    ),
}

# --- POST-OTTOMAN (République, Atatürk, coups d'État...)
# NB : pas de politiciens ACTUELS (Erdoğan, Davutoğlu, Gül, Sezer...)
# ; pas de "Cumhuriyet" nu (signature officielle) ; pas de coups nus.


REGEX_POST = {
    'tr': (
        # PAS les toponymes institutionnels (aéroport, université, centre
        # culturel...) : seuls les usages historiques comptent.
        r"(Atat[üu]rk(?!['’]?(?:n[ıi]n|un)?\s*(?:Havaliman\w*|[Üü]niversite\w*|K[üu]lt[üu]r\s+Merkez\w*|Orman\s+[Çç]iftli\w*|Spor\s+Salon\w*|[Ll]isesi\w*|Stadyum\w*|[Bb]araj\w*|Hastane\w*|Cadde\w*|Bulvar\w*|[İi]lkokulu|[Oo]rtaokulu))"
        r"|Mustafa Kemal(?! ?[Üü]niversite)"
        r"|Kurtulu[şs] Sava[şs][ıi]"
        r"|Cumhuriyet'in ilan|Cumhuriyet Bayram"
        r"|Cumhuriyet tarihi(?:nin|nde|deki)?\b(?!\s*(?:rekor|en\b))"
        r"|(?<!\d)1923(?!\d)"
        # PAS les rues, écoles, universités, parcs homonymes ; PAS les
        # homonymes modernes (journalistes, responsables associatifs...).
        r"|[İi]n[öo]n[üu](?!['’]?(?:n[ıi]n|un)?\s*(?:[İi]lkokul\w*|Ortaokul\w*|[Ll]isesi\w*|Mesleki|Anadolu|[Üü]niversite\w*|Cadde\w*|[Bb]ulvar\w*|Park\w*|Mahalle\w*|Stadyum\w*|Hastane\w*|Havaliman\w*|Gen[çc]lik\s+Merkez\w*|T[ıi]p\s+Merkez\w*|Spor))"
        r"|Celal Bayar|Cemal\s+G[üu]rsel|Cevdet Sunay|Korut[üu]rk"   # v10 : bare Gürsel retiré (11/11 homonymes : Gürsel Ekmekci, Gürsel Baran...)
        r"|Kenan Evren|Evren D[öo]nemi"
        r"|Turgut\s+[Öö]zal(?!['’]?(?:n[ıi]n|un)?\s*(?:[Üü]niversite\w*|T[ıi]p\s+Merkez\w*|Hastane\w*))"   # v10 : PAS "Turgut Özal Tıp Merkezi/Üniversitesi"
        r"|Rahmetli\s+[Öö]zal\b"
        r"|S[üu]leyman\s+Demirel(?!['’]?(?:n[ıi]n|un)?\s*(?:[Üü]niversite\w*|[İi]lkokul\w*|Ortaokul\w*|[Ll]isesi\w*|Mesleki|Anadolu|Havaliman\w*|[Bb]ulvar\w*|Hastane\w*|K[üu]lt[üu]r\s+Merkez\w*|Spor))"
        r"|Adnan\s+Menderes(?!['’]?(?:n[ıi]n|un)?\s*(?:[Üü]niversite\w*|Havaliman\w*|Mahalle\w*|[İi]lkokul\w*|Ortaokul\w*|[Ll]isesi\w*|Mesleki|Anadolu|[Bb]ulvar\w*|Hastane\w*|K[üu]raathane\w*|Spor))"
        r"|(?:Demirel|Menderes)\s+(?:D[öo]nemi|H[üu]k[üu]meti)"
        r"|Rahmetli\s+(?:Demirel|Menderes|Erbakan|[Öö]zal|Ecevit)"   # usage historique explicite ("feu X")
        r"|Ecevit(?!['’]?(?:n[ıi]n|un)?\s*(?:[Bb]ulvar\w*|Park\w*|[Üü]niversite\w*|[İi]lkokul\w*|[Oo]rtaokul\w*|[Ll]isesi\w*|Mesleki|Stadyum\w*|Spor))"   # v10 : PAS Bülent Ecevit Bulvarı/Parkı/Üniversitesi
        r"|Erbakan(?!['’]?(?:n[ıi]n|un)?\s*(?:[Üü]niversite\w*|[İi]lkokul\w*|Ortaokul\w*|[Ll]isesi\w*|Mesleki|Anadolu|Hastane\w*|[Bb]ulvar\w*|Cadde\w*|Spor))"
        r"|Tansu [Çç]iller"
        r"|[İi]stiklal\s+Harbi\w*"                              # v10 : guerre d'indépendance (PAS la simple lecture de l'İstiklal Marşı en cérémonie)
        r"|[İi][şs]gal\w*\s+kurtulu[şs]\w*|kurtulu[şs]\s+g[üu]n[ü]\b"   # v10 : commémorations "düşman işgalinden kurtuluş" (Havran, İzmit, Maraş...)
        r"|askeri darbe|darbe (?:giri[şs]imi|d[öo]nemi)"
        r"|B[üu]y[üu]k Taarruz"
        r"|(?:12 Eyl[üu]l|12 Mart|28 [Şş]ubat)(?!\s+(?:Pazartesi|Sal[ıi]|[Çç]ar[şs]amba|Per[şs]embe|Cumartesi|Pazar))"   # PAS la simple date du calendrier
        r"|[Çç]ok parti(?:li)? d[öo]nem|tek parti(?:li)? d[öo]nem)"
    ),
    'fr': (
        r"(mustafa kemal|atat[üu]rk|k[ée]malisme?|k[ée]malis\w*"
        r"|guerre d'ind[ée]pendance|in[öo]n[üu]|bayar|g[üu]rsel"
        r"|kenan evren|[öo]zal|demirel|menderes|ecevit|erbakan|[çc]iller"
        r"|coups? (?:d.[ée]tat )?(?:de )?(?:1960|1971|1980|1997)"
        r"|putsch (?:de )?(?:1960|1971|1980|1997)"
        r"|proclamation de la r[ée]publique|abolition du califat"
        r"|trait[ée] (?:de )?lausanne|trait[ée] (?:de )?s[èe]vres|moudros"
        r"|(?<!\d)1923(?!\d))"
    ),
    'en': (
        r"(mustafa kemal|atat[üu]rk|kemalism|kemalist|war of independence"
        r"|inonu|bayar|gursel|kenan evren|turgut ozal|demirel|menderes"
        r"|ecevit|erbakan|ciller"
        r"|military coup|coup of (?:1960|1971|1980|1997)"
        r"|proclamation of the republic|abolition of the caliphate"
        r"|treaty of lausanne|treaty of s[èe]vres|mudros"
        r"|single[- ]party era|(?<!\d)1923(?!\d))"
    ),
}

# --- Regex "histoire" = générique OU l'une des périodes (construit, pas dupliqué)
REGEX_HISTOIRE = {
    lang: r"(?:" + GENERIC[lang] + r"|" + REGEX_PRE[lang] + r"|"
          + REGEX_OTTO[lang] + r"|" + REGEX_POST[lang] + r")"
    for lang in GENERIC
}

REGEXES = {
    'GEN':  {lang: re.compile(p, re.IGNORECASE) for lang, p in GENERIC.items()},
    'PRE':  {lang: re.compile(p, re.IGNORECASE | re.MULTILINE) for lang, p in REGEX_PRE.items()},
    'OTTO': {lang: re.compile(p, re.IGNORECASE) for lang, p in REGEX_OTTO.items()},
    'POST': {lang: re.compile(p, re.IGNORECASE) for lang, p in REGEX_POST.items()},
    'HIST': {lang: re.compile(p, re.IGNORECASE | re.MULTILINE) for lang, p in REGEX_HISTOIRE.items()},
}

_VENUE_MODERN_FULL = re.compile(
    r'(?:(?:Çırağan|Dolmabahçe|Beylerbeyi)\s+Saray\w*'
    r'|Vahd(?:ettin|eddin)\s+Köşkü\w*'
    r'|Rami\s+Kütüphanesi\w*'
    r'|Topkap[ıi]\s+Saray\w*'
    r'|Kurşunlu\s+Cami\w*'
    r'|Fatih\s+Cami\w*'
    r'|Valide\s+Sultan\s+Cami\w*'
    r'|Piyale\s+Paşa\s+Cami\w*'
    r'|Mercan\s+Yeni\s+Cami\w*'
    r'|Sultanahmet'
    r'|Eyüp\s+Sultan'
    r'|Ayasofya)',
    re.IGNORECASE,
)
_VENUE_HISTORICAL_CTX = re.compile(r'tarihî\s+kışla|kültürel\s+miras|19\.\s*yüzyıl|medrese|Farsça|tarihî\s+ve\s+kültürel\s+önem|vakıf\s+eser|mahya|At\s+Rampas|padişah|tebdili\s+kıyafet|Adalet\s+Kulesi|tarihî\s+Darphane|resim\s+müzesi|restorasyon\s+sonrası|eski\s+müdire|Karahisari|el\s+yazması|minyatür|Topkap[ıi]\s+Saray\w*\s+Saat\s+Müze|Topkap[ıi]\s+Saray\w*\s+Darphane-i\s+Amire|ziyaretçi\s+kabul|yeniden\s+ziyarete|tarihi\s+kasırlar|müzecilik\s+kriterleri|Kurşunlu[\s\S]{0,300}Nevşehir[\s\S]{0,300}(?:turizme\s+kazand|restorasyon)|Diyarbakır[\s\S]{0,300}Kurşunlu[\s\S]{0,300}cuma\s+namaz', re.IGNORECASE)
_VENUE_MODERN_CTX = re.compile(
    r'görüş|kabul|yemek|kahvaltı|toplantı|zirve|konferans|müzakere|'
    r'canlı\s+bağlantı|video|helikopter|karşıl|ağırlad|misafir|hediye|takdim|'
    r'bir\s+araya|geçti|geldi|hareket\s+etti|konuk|cenaze|musalla|hazire|defned|'
    r'miting|kongre|selfie|fotoğraf|festival|NATO|Uber|otopark|inşaat|düzenlen|'
    r'sahne|canlı\s+yayın|cuma\s+namazı|çıkış|işgal|bira|seçim|Formula|F1|'
    r'ahirete|tabut|toprağa|mezar|kabir|ödül|sohbet|ofis|dezenfekt|koronavirüs|turnike|turizme\s+kazand|engelsiz|seslendir|gönüllü',
    re.IGNORECASE,
)


def _filtre_lieux_modernes(txt):
    matches = list(REGEXES['OTTO']['tr'].finditer(txt))
    if not matches:
        return txt
    spans = []
    for match in matches:
        is_venue = bool(_VENUE_MODERN_FULL.fullmatch(match.group(0)))
        if not is_venue and match.group(0).lower() == 'fatih sultan mehmet':
            is_venue = bool(re.match(r'\s+Cami', txt[match.end():], re.IGNORECASE))
        if not is_venue:
            return txt
        if match.group(0).lower() == 'ayasofya' and re.search(
            r'Ayasofya[\s\S]{0,300}(?:zincir|restorasyon|galer|ibadete\s+aç|kapıların\w*\s+(?:hamd\s+olsun\s+)?açtı|kilise)',
            txt,
            re.IGNORECASE,
        ):
            return txt
        context = txt[max(0, match.start() - 400):match.end() + 400]
        if match.group(0).lower() == 'ayasofya' and (
            not re.search(r'cuma\s+namazı', context, re.IGNORECASE)
            or re.search(r'zincir|restorasyon|galer|ibadete\s+aç|kilise', context, re.IGNORECASE)):
            return txt
        if _VENUE_HISTORICAL_CTX.search(context):
            return txt
        if not _VENUE_MODERN_CTX.search(context):
            return txt
        spans.append(match.span())
    for start, end in reversed(spans):
        txt = txt[:start] + ' ' * (end - start) + txt[end:]
    return txt


# =====================================================================
# 3. CLASSIFICATION EN 2 ÉTAPES
# =====================================================================

def texte_net(texte):
    return FORMULES_OFFICIELLES.sub('', str(texte))

def detecter(texte, lang):
    """Renvoie (histoire, pre, otto, post) pour un texte et sa langue."""
    if lang not in REGEXES['HIST']:
        lang = 'tr'   # langue non couverte : on tente le turc
    txt = texte_net(texte)
    if lang == 'tr':
        txt = _filtre_lieux_modernes(txt)
    hist = bool(REGEXES['HIST'][lang].search(txt))
    if not hist:
        return False, False, False, False
    pre = bool(REGEXES['PRE'][lang].search(txt))
    otto = bool(REGEXES['OTTO'][lang].search(txt))
    post = bool(REGEXES['POST'][lang].search(txt))
    return True, pre, otto, post

if tqdm is not None:
    tqdm.pandas(desc="Classification des articles", unit="article")
    resultats = df.progress_apply(
        lambda r: detecter(r['contenu'], r.get('langue', 'tr')), axis=1
    )
else:
    print("(tqdm absent : classification sans barre de progression)")
    resultats = df.apply(
        lambda r: detecter(r['contenu'], r.get('langue', 'tr')), axis=1
    )
df['Mentions_histoire'] = [r[0] for r in resultats]
df['mentions_pre_ottoman'] = [r[1] for r in resultats]
df['mentions_ottoman'] = [r[2] for r in resultats]
df['mentions_post_ottoman'] = [r[3] for r in resultats]

# =====================================================================
# 4. STATISTIQUES
# =====================================================================

print("\n" + "=" * 60)
print("STATISTIQUES")
print("=" * 60)
n = len(df)
nh = df['Mentions_histoire'].sum()
print(f"Articles parlant d'histoire : {nh} ({nh / n * 100:.1f} % du corpus)")
for col, label in [('mentions_pre_ottoman', 'pré-ottoman'),
                   ('mentions_ottoman', 'ottoman'),
                   ('mentions_post_ottoman', 'post-ottoman')]:
    c = df[col].sum()
    print(f"  {label:14s}: {c:5d}  ({c / n * 100:.1f} % du corpus, "
          f"{c / max(nh, 1) * 100:.1f} % des articles histoire)")
hors = nh - (df['mentions_pre_ottoman'] | df['mentions_ottoman']
             | df['mentions_post_ottoman']).sum()
print(f"  {'hors périodes':14s}: {hors:5d}  ({hors / max(nh, 1) * 100:.1f} % "
      f"des articles histoire : générique seul)")

par_langue = df.groupby('langue')['Mentions_histoire'].mean() * 100
print("\nPart d'articles histoire par langue :")
for lang, pct in par_langue.items():
    print(f"  {lang}: {pct:.1f} %")

# =====================================================================
# 5. NUAGES DE MOTS
# =====================================================================

STOP_TOKENS = {"bir", "ve", "ile", "için", "daha", "çok", "kadar", "the",
               "and", "of", "in", "to", "a", "de", "la", "le", "les", "des",
               # verbes auxiliaires / fonctionnels turcs (aucune valeur thématique)
               "olmak", "yapmak", "etmek", "almak", "vermek", "gelmek",
               "gitmek", "demek", "bulunmak", "edebilmek", "yapılmak",
               "olunmak", "edilmek", "alınmak", "verilmek", "gelmiş",
               # pied de page légal du site, répété dans chaque article
               "hak", "hakları", "yasak", "kullanmak", "kullanım", "dağıtmak",
               "fotoğraf", "video", "yazı", "site", "haber", "uymak",
               "yayımlamak", "bireysel", "kesinlik", "uyarmak", "işlem",
               "kopyalamak", "saklı", "yasal", "kısıtmak", "doküman",
               "sair", "çoğaltmak", "aynun", "uanatmak", "iser", "ikir",
               # déchets du lemmatiseur + tokens génériques
               "<", "<unknown>", "do", "yıl", "yer", "sayı", "yeni",
               "sosyal", "medya", "iletişim", "takip", "hesap",
               "başkanlık", "başkan", "belediye"}

def charger_mots(cellule):
    """Re-transforme la chaîne stockée en CSV en vraie liste de lemmes."""
    try:
        liste = ast.literal_eval(str(cellule))
        return [str(m).strip().lower() for m in liste if str(m).strip()]
    except (ValueError, SyntaxError):
        return []

def texte_sous(sous_df):
    """Concatène les lemmes de TOUTES les lignes d'un sous-ensemble.
    Chaque cellule est évaluée SÉPARÉMENT (ast.literal_eval ne sait lire
    qu'une seule liste à la fois, d'où le bug de la version précédente)."""
    mots = []
    for cellule in sous_df['contenu_lemmatise']:
        mots.extend(charger_mots(cellule))
    mots = [m for m in mots if len(m) > 2 and m not in STOP_TOKENS]
    return " ".join(mots)

CATEGORIES = [
    ('histoire', 'Mentions_histoire'),
    ('pre_ottoman', 'mentions_pre_ottoman'),
    ('ottoman', 'mentions_ottoman'),
    ('post_ottoman', 'mentions_post_ottoman'),
]

def dessiner_nuages():
    try:
        from wordcloud import WordCloud
        import matplotlib
        matplotlib.use('Agg')
        import matplotlib.pyplot as plt
    except ImportError as e:
        print(f"\nNuages de mots ignorés (bibliothèque manquante : {e})")
        return

    font = FONT_PATH if os.path.exists(FONT_PATH) else None
    if font is None:
        print("\nATTENTION : police non trouvée, les caractères turcs "
              "(ş, ğ, ı...) risquent de ne pas s'afficher.")

    os.makedirs(DOSSIER_NUAGES, exist_ok=True)

    couples = [(cat, col, lang)
               for cat, col in CATEGORIES
               for lang in sorted(df['langue'].dropna().unique())]
    iterateur = (tqdm(couples, desc="Nuages de mots", unit="nuage")
                 if tqdm is not None else couples)

    for cat, col, lang in iterateur:
        sous = df[(df[col]) & (df['langue'] == lang)]
        texte = texte_sous(sous)
        n_mots = len(texte.split())
        if n_mots < MIN_MOTS:
            print(f"  nuage_{cat}_{lang} : seulement {n_mots} mots, ignoré")
            continue
        wc = WordCloud(width=1200, height=700,
                       background_color='white',
                       font_path=font,
                       collocations=False,      # pas de bigrammes
                       random_state=42).generate(texte)
        plt.figure(figsize=(12, 7))
        plt.imshow(wc, interpolation='bilinear')
        plt.axis('off')
        plt.title(f"{cat} — {lang} ({len(sous)} articles)")
        chemin = os.path.join(DOSSIER_NUAGES, f"nuage_{cat}_{lang}.png")
        plt.savefig(chemin, dpi=150, bbox_inches='tight')
        plt.close()
        print(f"  {chemin} ({n_mots} mots)")

print("\n" + "=" * 60)
print("NUAGES DE MOTS")
print("=" * 60)
dessiner_nuages()

# =====================================================================
# 6. TRINÔMES DE LEMMES CARACTÉRISTIQUES (un fichier .txt par catégorie)
# =====================================================================
# Pour chaque catégorie, on cherche les trinômes (suite de 3 lemmes)
# les plus CARACTÉRISTIQUES : présents dans la catégorie, rares dans le
# reste du corpus. Score type TF-IDF :
#     score = f_cat * log( f_cat / f_autres )
# où f_cat = fréquence du trinôme DANS la catégorie et f_autres = sa
# fréquence DANS le reste du corpus (avec lissage pour éviter la
# division par zéro). Un trinôme commun partout a un score ~ 0 ; un
# trinôme typique de la catégorie a un score élevé.

DOSSIER_TRINOMES = "trinomes"
TOP_N = 50        # nb de trinômes gardés par catégorie
MIN_OCC = 5       # nb minimal d'occurrences dans la catégorie (anti-bruit)

def trigrames_de(sous_df):
    """Compte les trinômes de lemmes (nettoyés) d'un sous-ensemble.
    Même nettoyage que pour les nuages : chaque cellule est évaluée
    SÉPARÉMENT avec ast.literal_eval, tokens < 3 lettres et STOP_TOKENS
    retirés (sinon on récupère 'de bir yapmak' partout)."""
    compteur = Counter()
    for cellule in sous_df['contenu_lemmatise']:
        mots = [m for m in charger_mots(cellule)
                if len(m) > 2 and m not in STOP_TOKENS]
        for tri in zip(mots, mots[1:], mots[2:]):
            compteur[tri] += 1
    return compteur

def trinomes_caracteristiques(col):
    """Renvoie les TOP_N trinômes les plus discriminants de la colonne col
    sous forme de liste (trinôme, nb_dans, nb_hors, score)."""
    dans = trigrames_de(df[df[col]])
    hors = trigrames_de(df[~df[col]])
    n_in = sum(dans.values())
    n_out = sum(hors.values())
    scores = []
    for tri, c_in in dans.items():
        if c_in < MIN_OCC:
            continue
        f_in = c_in / n_in
        f_out = (hors.get(tri, 0) + 0.5) / (n_out + 1)   # lissage
        scores.append((tri, c_in, hors.get(tri, 0), f_in * math.log(f_in / f_out)))
    scores.sort(key=lambda x: (-x[3], -x[1]))
    return scores[:TOP_N]

print("\n" + "=" * 60)
print(f"TRINÔMES CARACTÉRISTIQUES (top {TOP_N}, min {MIN_OCC} occurrences)")
print("=" * 60)
os.makedirs(DOSSIER_TRINOMES, exist_ok=True)

for cat, col in tqdm(CATEGORIES, desc="Trinômes", unit="catégorie") \
        if tqdm is not None else CATEGORIES:
    top = trinomes_caracteristiques(col)
    chemin = os.path.join(DOSSIER_TRINOMES, f"trinomes_{cat}.txt")
    with open(chemin, "w", encoding="utf-8") as f:
        f.write(f"Top {TOP_N} trinômes de lemmes les plus caractéristiques — {cat}\n")
        f.write(f"(score = f_cat * ln(f_cat / f_autres) ; {TOP_N} meilleurs, "
                f"min {MIN_OCC} occurrences dans la catégorie)\n\n")
        f.write(f"{'rang':>4}  {'score':>8}  {'cat.':>5}  {'autres':>6}  trinôme\n")
        f.write("-" * 70 + "\n")
        for rang, (tri, c_in, c_out, score) in enumerate(top, 1):
            f.write(f"{rang:>4}  {score:>8.4f}  {c_in:>5}  {c_out:>6}  "
                    f"{' '.join(tri)}\n")
    print(f"  {chemin} ({len(top)} trinômes)")


# =====================================================================
# 7. SAUVEGARDE
# =====================================================================

df.to_csv(FICHIER_SORTIE, index=False, encoding='utf-8-sig')
print(f"\nRésultats sauvegardés dans {FICHIER_SORTIE}")

# =====================================================================
# 8. ÉVOLUTION TEMPORELLE DES THÉMATIQUES (dataframes + barplots)
# =====================================================================
# Part de `df` (les articles vient d'être classés ci-dessus) et produit,
# dans le dossier `evolution/` :
#   - comptages_themes_annee.csv / comptages_themes_mois.csv :
#       nombre d'articles par thème et par période, avec le total des
#       articles de la période (toutes rubriques confondues)
#   - parts_themes_mois.csv : part de chaque thème dans l'activité
#       générale du site, en % (articles du thème du mois / total du mois)
#   - effectifs_themes_mois.png / parts_themes_mois.png : barplots
#     MENSUELS, un subplot par thème
#
# La colonne `date` est normalisée avec la MEME logique que le scraper
# (formats ISO, JJ.MM.AAAA, mois turcs et anglais). Les articles sans date
# valide sont exclus de ces agrégations (leur nombre est affiché).
# Les agrégations sont réindexées sur TOUTE la plage de périodes : un mois
# sans aucun article daté apparaît avec des zéros (trous visibles).

DOSSIER_EVOLUTION = "evolution"

# (colonne booléenne, label affiché, couleur) — les colonnes sont celles
# créées par la classification de la section 3 ; CATEGORIES (section 5)
# donne les mêmes couples (label, colonne).
COULEURS_THEMES = {'histoire': 'steelblue', 'pre_ottoman': 'saddlebrown',
                   'ottoman': 'darkred', 'post_ottoman': 'darkgreen'}
THEMES_EVO = [(col, cat, COULEURS_THEMES[cat]) for cat, col in CATEGORIES]

# Mois textuels rencontrés sur le site (turc et anglais), pour la
# normalisation des dates — identiques à ceux du scraper.
MOIS_TR = {"ocak": 1, "şubat": 2, "mart": 3, "nisan": 4, "mayıs": 5,
           "haziran": 6, "temmuz": 7, "ağustos": 8, "eylül": 9, "ekim": 10,
           "kasım": 11, "aralık": 12}
MOIS_EN = {"january": 1, "february": 2, "march": 3, "april": 4, "may": 5,
           "june": 6, "july": 7, "august": 8, "september": 9, "october": 10,
           "november": 11, "december": 12}


def lower_tr(texte):
    """Minuscules TURQUES : 'I' -> 'ı' et 'İ' -> 'i' avant lower().

    Sans cela, "22 KASIM 2019".lower() donne "kasim" (i avec point) alors
    que MOIS_TR attend "kasım" (ı sans point) : le mois serait introuvable.
    Aucun mois anglais ne contient de 'i', cette normalisation ne les
    affecte donc pas.
    """
    return texte.replace('İ', 'i').replace('I', 'ı').lower()


def parse_date(brut):
    """Normalise une date vers "AAAA-MM-JJ", ou "" si introuvable.

    Formats reconnus : "2021-03-15" et variantes (année d'abord),
    "15.03.2021" / "15/03/2021" / "15 03 2021" (jour d'abord),
    "15 Mart 2021" / "15 MART 2021" (mois turc),
    "March 15, 2021" / "15 March 2021" (mois anglais).
    """
    if brut is None or (isinstance(brut, float) and math.isnan(brut)):
        return ""
    texte = lower_tr(str(brut).strip())
    if not texte:
        return ""
    # 1) mois textuels turcs : "15 mart 2021"
    m = re.search(r"\b(\d{1,2})\s+([a-zçğıöşü]+)\s+(\d{4})\b", texte)
    if m and m.group(2) in MOIS_TR:
        mois, jour, annee = MOIS_TR[m.group(2)], int(m.group(1)), int(m.group(3))
        if 1 <= mois <= 12 and 1 <= jour <= 31:
            return f"{annee:04d}-{mois:02d}-{jour:02d}"
    # 2) mois textuels anglais : "march 15, 2021" puis "15 march 2021"
    m = re.search(r"\b([a-z]+)\s+(\d{1,2}),?\s+(\d{4})\b", texte)
    if m and m.group(1) in MOIS_EN:
        mois, jour, annee = MOIS_EN[m.group(1)], int(m.group(2)), int(m.group(3))
        if 1 <= jour <= 31:
            return f"{annee:04d}-{mois:02d}-{jour:02d}"
    m = re.search(r"\b(\d{1,2})\s+([a-z]+)\s+(\d{4})\b", texte)
    if m and m.group(2) in MOIS_EN:
        mois, jour, annee = MOIS_EN[m.group(2)], int(m.group(1)), int(m.group(3))
        if 1 <= jour <= 31:
            return f"{annee:04d}-{mois:02d}-{jour:02d}"
    # 3) année d'abord : "2021-03-15" et variantes
    m = re.search(r"\b(\d{4})[-./ ](\d{1,2})[-./ ](\d{1,2})\b", texte)
    if m:
        annee, mois, jour = int(m.group(1)), int(m.group(2)), int(m.group(3))
        if 1 <= mois <= 12 and 1 <= jour <= 31:
            return f"{annee:04d}-{mois:02d}-{jour:02d}"
    # 4) jour d'abord : "15.03.2021", "15/03/2021", "15 03 2021"
    m = re.search(r"\b(\d{1,2})[-./ ](\d{1,2})[-./ ](\d{4})\b", texte)
    if m:
        jour, mois, annee = int(m.group(1)), int(m.group(2)), int(m.group(3))
        if 1 <= mois <= 12 and 1 <= jour <= 31:
            return f"{annee:04d}-{mois:02d}-{jour:02d}"
    return ""


def agreger_themes(data, frequence):
    """Compte les articles par période ('M' = mois, 'Y' = année).

    Renvoie un dataframe indexé par le début de période (timestamp), avec
    une colonne par thème (somme des booléens = nombre d'articles) et une
    colonne `total_articles` (toutes thématiques confondues).

    L'index est RÉINDEXÉ sur toute la plage de périodes : une période sans
    aucun article daté apparaît avec des zéros, au lieu d'être sautée
    silencieusement (les trous de couverture deviennent visibles).
    """
    d = data.dropna(subset=['date_article']).copy()
    d['periode'] = d['date_article'].dt.to_period(frequence)
    cols = [col for col, _, _ in THEMES_EVO]
    compte = d.groupby('periode')[cols].sum().astype(int)
    compte['total_articles'] = d.groupby('periode').size()
    if len(compte):
        plage = pd.period_range(compte.index.min(), compte.index.max(),
                                freq=frequence)
        compte = compte.reindex(plage, fill_value=0)
    compte.index = compte.index.to_timestamp()
    compte.index.name = 'periode'
    return compte


def index_pour_csv(tableau, frequence):
    """Formate l'index de période en texte lisible ('2021-03' ou '2021')."""
    t = tableau.copy()
    if frequence == 'M':
        t.index = t.index.strftime('%Y-%m')
        t.index.name = 'mois'
    else:
        t.index = t.index.strftime('%Y')
        t.index.name = 'annee'
    return t


def renommer_themes(tableau):
    """Renomme les colonnes booléennes en labels lisibles pour les graphs."""
    return tableau.rename(columns={col: label for col, label, _ in THEMES_EVO})[
        [label for _, label, _ in THEMES_EVO]]


def barplots_evolution(valeurs, frequence, titre, ylabel, chemin):
    """Un subplot vertical de barres par thème.

    `valeurs` : dataframe indexé par timestamp, une colonne par thème
    (déjà renommée avec les labels lisibles).
    """
    import matplotlib
    matplotlib.use('Agg')           # backend sans interface (export PNG)
    import matplotlib.pyplot as plt

    labels = [label for _, label, _ in THEMES_EVO]
    periodes = [p.strftime('%Y-%m' if frequence == 'M' else '%Y')
                for p in valeurs.index]
    positions = list(range(len(valeurs)))
    # ~24 ticks maximum pour ne pas surcharger l'axe des x
    pas = max(1, math.ceil(len(valeurs) / 24))
    ticks = positions[::pas]

    fig, axes = plt.subplots(len(labels), 1, sharex=True,
                             figsize=(16, 3.4 * len(labels)))
    for ax, label, (_, _, couleur) in zip(axes, labels, THEMES_EVO):
        # NaN (mois sans aucun article : part indéfinie) tracée à 0 ;
        # le CSV, lui, conserve les cellules vides.
        ax.bar(positions, valeurs[label].fillna(0), color=couleur, width=0.8)
        ax.set_ylabel(ylabel)
        ax.set_title(label, loc='left', fontsize=11)
        ax.grid(axis='y', alpha=0.3)
        ax.set_axisbelow(True)
    axes[-1].set_xticks(ticks)
    axes[-1].set_xticklabels([periodes[i] for i in ticks],
                             rotation=45, ha='right')
    fig.suptitle(titre, fontsize=13)
    fig.tight_layout(rect=[0, 0, 1, 0.99])
    fig.savefig(chemin, dpi=150, bbox_inches='tight')
    plt.close(fig)
    print(f"  {chemin}")


print("\n" + "=" * 60)
print("ÉVOLUTION TEMPORELLE DES THÉMATIQUES")
print("=" * 60)

# Préparation : dates normalisées + exclusion des articles sans date
_df_evo = df.copy()
_df_evo['date_iso'] = _df_evo['date'].fillna('').apply(parse_date)
_df_evo['date_article'] = pd.to_datetime(
    _df_evo['date_iso'].replace('', pd.NA), format='%Y-%m-%d', errors='coerce')
nb_sans_date = int(_df_evo['date_article'].isna().sum())
if nb_sans_date:
    print(f"ATTENTION : {nb_sans_date} articles sans date valide "
          "(exclus des agrégations temporelles)")
_bornes = _df_evo['date_article'].dropna()
if len(_bornes):
    print(f"Période couverte : {_bornes.min():%Y-%m-%d} -> {_bornes.max():%Y-%m-%d}")

os.makedirs(DOSSIER_EVOLUTION, exist_ok=True)

# Dataframes de comptages (année ET mois)
# Seuls les barplots sont mensuels ; le dataframe annuel est gardé
# pour les tableaux.
for frequence, nom in [('Y', 'annee'), ('M', 'mois')]:
    compte = agreger_themes(_df_evo, frequence)
    csv_path = os.path.join(DOSSIER_EVOLUTION, f'comptages_themes_{nom}.csv')
    index_pour_csv(compte, frequence).to_csv(csv_path, encoding='utf-8-sig')
    print(f"{csv_path} ({len(compte)} périodes)")

# Barplot des effectifs, MENSUEL
_compte_m = agreger_themes(_df_evo, 'M')
_png_path = os.path.join(DOSSIER_EVOLUTION, 'effectifs_themes_mois.png')
barplots_evolution(renommer_themes(_compte_m), 'M',
                   "Nombre d'articles mentionnant chaque thème — par mois",
                   "Articles", _png_path)

# Part de chaque thème dans l'activité générale du site, par mois
_cols = [col for col, _, _ in THEMES_EVO]
_parts = _compte_m[_cols].div(_compte_m['total_articles'], axis=0) * 100
_parts_csv = os.path.join(DOSSIER_EVOLUTION, 'parts_themes_mois.csv')
index_pour_csv(_parts, 'M').to_csv(_parts_csv, encoding='utf-8-sig')
print(f"{_parts_csv} ({len(_parts)} mois)")
_png_path = os.path.join(DOSSIER_EVOLUTION, 'parts_themes_mois.png')
barplots_evolution(renommer_themes(_parts), 'M',
                   "Part de chaque thème dans l'activité générale du site — par mois",
                   "% des articles du mois", _png_path)

print(f"\nÉvolution sauvegardée dans ./{DOSSIER_EVOLUTION}/")