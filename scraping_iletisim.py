#!/usr/bin/env python3
"""Scraper du site https://www.iletisim.gov.tr (Cumhurbaskanligi Iletisim Baskanligi).

OBJECTIF
========
Recuperer l'integralite du contenu textuel publie sur le site :
  1. les articles HTML (actualites, annonces, tribunes, presse locale et
     etrangere, versions anglaises) -> texte brut,
  2. les documents PDF (bulletins de desinformation, reglements, guides...)
     -> telecharges puis convertis en texte.

COMMENT LE SITE EST ORGANISE (constat fait a l'inspection)
=========================================================
- Le sitemap.xml ne reference que ~19 pages statiques : les articles n'y sont pas.
- Les articles vivent dans des pages de listing paginees, une par rubrique :
      /turkce/haberler            -> articles d'actualite
      /turkce/duyurular           -> annonces officielles
      /turkce/cumhurbaskanimizin_kaleminden -> tribunes du president
      /turkce/dis_basinda_turkiye -> revue de presse etrangere
      /turkce/yerel_basin         -> revue de presse locale
      (meme arborescence sous /english/)
  La pagination fonctionne par pas de 9 articles : ..."/turkce/haberler/P9",
  "/P18", etc. Le lien "derniere page" de la barre de navigation donne
  l'offset maximal (ex. P13266), ce qui permet d'enumerer toutes les pages
  sans cliquer sur "suivant" 1475 fois.
- Chaque article a une URL de la forme .../<rubrique>/detay/<slug> et son
  contenu est isole dans un <div id="content_original_tr_TR"> (ou "_en_US"
  pour les pages anglaises), ce qui permet d'extraire le texte sans les menus,
  ni le pied de page.
- Les bulletins de desinformation ne sont pas des pages HTML mais des PDF
  lies depuis /turkce/dezenformasyon-bulteni (pagination par pas de 100) et
  depuis diverses pages statiques (mevzuat, etik-komisyonu, basin-karti...).
- Le robots.txt du site autorise l'exploration ("User-agent: * / Allow"),
  le scraping se fait donc dans les regles, avec un parallelisme limite.

PIPELINE (5 phases, lancees dans cet ordre par le mode "all")
============================================================
  discover : enumere toutes les pages de listing de chaque rubrique et en
             extrait les URLs d'articles -> article_urls.txt
  scrape   : telecharge chaque page d'article et en extrait
             {url, titre, date, texte} -> articles.jsonl (1 JSON par ligne)
  csv      : assemble articles + PDFs en un CORPUS unique (type, titre,
             date ISO, lien, contenu) -> iletisim_gov_tr_corpus.csv (~65 Mo)
  txt      : (optionnel) variante fichier texte lisible
             -> iletisim_gov_tr_articles.txt
  pdfs     : trouve les liens PDF du domaine puis les telecharge -> pdfs/
             (~2,3 Go ; la liste des URLs est gardee dans pdf_urls.txt)
  pdftxt   : extrait le texte des PDFs telecharges (via pypdf) ; si un PDF
             n'a pas de couche texte (document scanne), il est rastérisé
             puis passe a l'OCR (Tesseract si installe, sinon EasyOCR)
             -> iletisim_gov_tr_pdfs.txt (~6 Mo)

UTILISATION
===========
    pip install requests beautifulsoup4 numpy pypdf pypdfium2 pillow
    python3 scrape.py all        # pipeline complet
  ou phase par phase : discover | scrape | csv | txt | pdfs | pdftxt | doctor.

TOUS les fichiers de sortie sont ecrits dans le dossier qui contient ce
script (OUT_DIR est derive de __file__, pas du repertoire courant).

OCR (couche de secours)
=======================
Les PDFs scannes sont des images : pypdf n'y trouve aucun texte. La phase
pdftxt les detecte (moins de ~50 caracteres par page) et les passe a l'OCR :
  - rasterisation des pages via pypdfium2 (pur pip, pas besoin de poppler) ;
  - reconnaissance via pytesseract+tesseract si installes (rapide), sinon
    EasyOCR (pur pip mais lent sur CPU ; les modeles (~100 Mo) sont
    telecharges automatiquement au premier lancement) ;
  - langue : turc + anglais (les documents sont en turc) ;
  - chaque texte OCR est mis en cache dans ocr_cache.jsonl : une relance ne
    refait jamais un OCR (une page OCR peut prendre 10-20 s sur CPU).
Pour le chemin Tesseract (recommande en local) : installer le binaire
    tesseract + le pack turc, ex. Debian/Ubuntu :
      sudo apt install tesseract-ocr tesseract-ocr-tur
    macOS : brew install tesseract tesseract-lang

REPRISE SUR INCIDENT
====================
Chaque phase est idempotente et relance sans tout refaire :
  - "scrape" relit articles.jsonl et ne retelcharge que les URLs manquantes ;
  - "pdfs" saute les PDFs deja presents et non vides dans pdfs/ ;
  - les URLs en echec sont journalisees dans failed.txt / failed_pdfs.txt
    (typ. un incident reseau temporaire) : relancer la phase suffit.

DUREES OBSERVEES (sur cette machine, ~20 workers pour les HTML)
==============================================================
  discover ~6 min, scrape ~30 min, csv/txt ~1 min, pdfs ~5 min, pdftxt ~7 min
  (+ OCR : 10-20 s par page scannee sur CPU, selon le moteur).
"""
import csv
import json
import os
import re
import shutil
import sys
import time
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urljoin
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

import numpy as np
import requests
from bs4 import BeautifulSoup

try:
    from pypdf import PdfReader
except ImportError:
    PdfReader = None

try:
    import pypdfium2 as pdfium
except ImportError:
    pdfium = None

try:
    import pytesseract
except ImportError:
    pytesseract = None

try:
    import easyocr
except ImportError:
    easyocr = None

BASE = "https://www.iletisim.gov.tr"
OUT_DIR = os.path.dirname(os.path.abspath(__file__))
URLS_FILE = os.path.join(OUT_DIR, "article_urls.txt")
WAYBACK_URLS_FILE = os.path.join(OUT_DIR, "article_urls_wayback.txt")
DATA_FILE = os.path.join(OUT_DIR, "articles.jsonl")
TXT_FILE = os.path.join(OUT_DIR, "iletisim_gov_tr_articles.txt")
CSV_FILE = os.path.join(OUT_DIR, "iletisim_gov_tr_articles.csv")
CORPUS_FILE = os.path.join(OUT_DIR, "iletisim_gov_tr_corpus.csv")
LIEN_MAX = 120
FAIL_FILE = os.path.join(OUT_DIR, "failed.txt")
PDF_DIR = os.path.join(OUT_DIR, "pdfs")
PDF_URLS_FILE = os.path.join(OUT_DIR, "pdf_urls.txt")
PDF_FAIL_FILE = os.path.join(OUT_DIR, "failed_pdfs.txt")
PDF_TXT_FILE = os.path.join(OUT_DIR, "iletisim_gov_tr_pdfs.txt")
OCR_CACHE_FILE = os.path.join(OUT_DIR, "ocr_cache.jsonl")
# Reglages OCR, surchargeables par variable d'environnement :
#   OCR_DPI       precision de rasterisation (defaut 150)
#   OCR_MAX_PAGES nombre max de pages OCR par PDF ; 0 = illimite. Un almanak
#                 de 1550 pages scannees represente plusieurs heures sur CPU.
OCR_MIN_CHARS_PER_PAGE = 50
OCR_DPI = int(os.environ.get("OCR_DPI", "150"))
OCR_MAX_PAGES = int(os.environ.get("OCR_MAX_PAGES", "0"))
OCR_LANGS_TESS = os.environ.get("OCR_LANGS_TESS", "tur+eng")
OCR_LANGS_EASY = os.environ.get("OCR_LANGS_EASY", "tr,en").split(",")
PDF_LISTING = "/turkce/dezenformasyon-bulteni"
# Pages a une seule vue (pas de pagination) qui portent des liens PDF.
STATIC_PAGES = [
    "/turkce/", "/turkce/kurum-hakkinda", "/turkce/vizyon-misyon", "/turkce/mevzuat",
    "/turkce/teskilat-semasi", "/turkce/baskan", "/turkce/baskanin-mesaji",
    "/turkce/basin-karti", "/turkce/international-press", "/turkce/uluslararasi-basin",
    "/turkce/genel-kariyer", "/turkce/kariyer", "/turkce/iletisim",
    "/turkce/konusmalar", "/turkce/raporlar", "/turkce/sikca-sorulan-sorular",
    "/turkce/etik-komisyonu", "/turkce/yayinlarimiz-kategori",
    "/turkce/bolge-mudurlukleri", "/turkce/yurt-disi-teskilati",
    "/english/", "/english/international-press",
]

SESSION_LOCAL = threading.local()

# Rubriques paginees dont les pages filles contiennent les articles (une
# URL d'article contient toujours "/detay/"). "dogrusu_ne" ("c'est vrai ?")
# n'a pas de page detay : elle est scannee mais ne rapporte rien.
SECTIONS = [
    "/turkce/haberler",
    "/turkce/duyurular",
    "/turkce/cumhurbaskanimizin_kaleminden",
    "/turkce/dis_basinda_turkiye",
    "/turkce/yerel_basin",
    "/english/haberler",
    "/english/duyurular",
    "/english/cumhurbaskanimizin_kaleminden",
    "/english/dis_basinda_turkiye",
    "/english/dogrusu_ne",
]

HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Accept-Language": "tr,en;q=0.8",
}

def session():
    """Retourne la Session requests du thread courant.

    Un objet Session par thread (stocke dans threading.local) : les sessions
    reutilisent la connexion TCP/TLS, ce qui accelere nettement les ~18 000
    requetes du pipeline, et le pool de connexions n'est pas partage entre
    threads.
    """
    if not hasattr(SESSION_LOCAL, "s"):
        s = requests.Session()
        s.headers.update(HEADERS)
        SESSION_LOCAL.s = s
    return SESSION_LOCAL.s

def fetch(url, tries=4, timeout=30):
    """Telecharge une page HTML et retourne son texte decode, ou None si echec.

    - 4 tentatives avec backoff croissant (1.5s, 3s, 4.5s, 6s) pour absorber
      les erreurs reseau ou les 5xx ponctuels.
    - 404 -> None immediatement (page inexistante, pas la peine d'insister).
    - L'encodage est detecte par le serveur puis verifie par chardet
      (apparent_encoding), car le site melange des en-tetes ISO-8859-9/UTF-8.
    """
    for attempt in range(tries):
        try:
            r = session().get(url, timeout=timeout)
            if r.status_code == 200:
                r.encoding = r.apparent_encoding or "utf-8"
                return r.text
            if r.status_code == 404:
                return None
        except (requests.RequestException, URLError):
            pass
        time.sleep(1.5 * (attempt + 1))
    return None

def discover_listing_pages(section):
    """Construit la liste complete des pages de listing d'une rubrique.

    Au lieu de suivre le lien "page suivante" page par page (1465 requetes
    sequentielles pour haberler), on lit l'URL "derniere page" de la barre
    de pagination de la premiere page (ex. P13266) et on deduit que la
    pagination est /P0, /P9, /P18, ... /P13266 (pas de 9 articles).
    """
    pages = [BASE + section]
    page0 = fetch(pages[0])
    if not page0:
        return pages
    max_p = 0
    for m in re.finditer(re.escape(BASE + section) + r"/P(\d+)", page0):
        max_p = max(max_p, int(m.group(1)))
    for off in range(9, max_p + 1, 9):
        pages.append(f"{BASE}{section}/P{off}")
    return pages

def extract_links(html, section):
    """Extrait d'une page de listing les URLs d'articles (contenant "/detay/").

    Passage principal via BeautifulSoup ; si rien n'est trouve (page atypique,
    HTML mal forme, variante servi par le site), repli sur une extraction par
    expression reguliere. Retourne un set d'URLs absolues ; le dedoublonnage
    est naturel car un meme article peut apparaitre sur plusieurs listings.
    """
    urls = set()
    soup = BeautifulSoup(html, "html.parser")
    for a in soup.find_all("a", href=True):
        h = a["href"]
        if "/detay/" in h and (section in h or h.startswith("/")):
            urls.add(urljoin(BASE, h))
    if not urls:
        for u in re.findall(r'href="([^"]*/detay/[^"]*)"', html):
            full = urljoin(BASE, u)
            if section in full or "/detay/" in full:
                urls.add(full)
    return urls

def phase_discover():
    """Phase 1 : enumere toutes les URLs d'articles du site.

    Pour chaque rubrique de SECTIONS : construire les pages de listing
    (discover_listing_pages), les telecharger en parallele (16 threads),
    collecter les liens "/detay/". Resultat deduplique, trie et ecrit dans
    article_urls.txt. ~14 000 URLs trouvees en pratique.
    """
    all_urls = set()
    for section in SECTIONS:
        pages = discover_listing_pages(section)
        if len(pages) == 1:
            print(f"[discover] ATTENTION {section}: aucune pagination detectee "
                  "(page atypique ou vide ?)", flush=True)
        print(f"[discover] {section}: {len(pages)} listing pages", flush=True)
        found = set()
        def work(u):
            """Telecharge une page de listing et en retourne les liens detay."""
            h = fetch(u)
            return extract_links(h, section) if h else set()
        with ThreadPoolExecutor(max_workers=16) as ex:
            for res in ex.map(work, pages):
                found |= res
        print(f"[discover] {section}: {len(found)} article urls", flush=True)
        if not found:
            slug = section.strip("/").replace("/", "_")
            debug_path = os.path.join(OUT_DIR, f"debug_{slug}.html")
            sample = fetch(BASE + section)
            if sample:
                with open(debug_path, "w", encoding="utf-8") as f:
                    f.write(sample)
                print(f"[discover] ATTENTION: 0 article pour {section} ; HTML "
                      f"sauvegarde pour diagnostic -> {debug_path}", flush=True)
        all_urls |= found
    with open(URLS_FILE, "w", encoding="utf-8") as f:
        f.write("\n".join(sorted(all_urls)))
    if not all_urls:
        print("[discover] ERREUR: 0 URL trouvee au total. Relancez "
              "'python3 scrape.py doctor' pour identifier la cause.", flush=True)
    print(f"[discover] TOTAL {len(all_urls)} urls -> {URLS_FILE}", flush=True)
    return all_urls

def discover_pdf_urls():
    """Trouve tous les liens PDF du domaine iletisim.gov.tr.

    Sources scannees :
      - la rubrique /turkce/dezenformasyon-bulteni et ses pages paginees
        (pas de 100, meme astuce que discover_listing_pages) ;
      - les pages statiques de STATIC_PAGES (mevzuat, etik-komisyonu,
        basin-karti, etc.).
    Les liens sortants (ex. mevzuat.gov.tr) sont ignores. La liste dedupliquee
    est ecrite dans pdf_urls.txt pour eviter de re-scanner au relancement.
    """
    urls = set()
    def harvest(html):
        """Collecte dans `urls` les liens .pdf du domaine presents dans une page."""
        for u in re.findall(r'href="([^"]+\.pdf(?:\?[^"\s]*)?)"', html):
            full = urljoin(BASE, u)
            if "iletisim.gov.tr" in full:
                urls.add(full)
    listing = fetch(BASE + PDF_LISTING)
    if listing:
        harvest(listing)
        max_p = 0
        for m in re.finditer(re.escape(BASE + PDF_LISTING) + r"/P(\d+)", listing):
            max_p = max(max_p, int(m.group(1)))
        for off in range(100, max_p + 1, 100):
            h = fetch(f"{BASE}{PDF_LISTING}/P{off}")
            if h:
                harvest(h)
        print(f"[pdfs] listing {PDF_LISTING}: {max_p // 100 + 1} pages", flush=True)
    for path in STATIC_PAGES:
        h = fetch(BASE + path)
        if h:
            harvest(h)
    with open(PDF_URLS_FILE, "w", encoding="utf-8") as f:
        f.write("\n".join(sorted(urls)))
    print(f"[pdfs] {len(urls)} pdf urls -> {PDF_URLS_FILE}", flush=True)
    return urls

def download_pdf(url):
    """Telecharge un PDF dans pdfs/ et retourne (url, statut, chemin).

    statut : "ok" (nouveau fichier), "exists" (deja la, on saute),
    "fail" (erreur reseau ou contenu non-PDF).

    Robustesse :
      - telechargement en flux (stream=True) pour ne pas charger un almanak
        de 300 Mo en RAM ;
      - ecriture dans un fichier temporaire ".part" puis os.replace() : en
        cas de coupure, aucun PDF tronque ne subsiste dans pdfs/ ;
      - verification du magic number b"%PDF-" : un HTML d'erreur envoye avec
        un nom .pdf ne passera pas ;
      - nom de fichier : derniere composante de l'URL, caracteres non ASCII
        remplaces par "_" (les noms turcs contiennent des accents URL-encodes),
        tronque a 120 caracteres.
    """
    name = re.sub(r"[^A-Za-z0-9._-]", "_", url.split("/uploads/")[-1].split("/dosyalar/")[-1])[-120:]
    if not name.lower().endswith(".pdf"):
        name += ".pdf"
    dest = os.path.join(PDF_DIR, name)
    if os.path.exists(dest) and os.path.getsize(dest) > 0:
        return url, "exists", dest
    try:
        r = session().get(url, timeout=180, stream=True)
        if r.status_code != 200:
            return url, "fail", None
        tmp = dest + ".part"
        with open(tmp, "wb") as f:
            for chunk in r.iter_content(65536):
                f.write(chunk)
        with open(tmp, "rb") as f:
            if f.read(5) != b"%PDF-":
                os.remove(tmp)
                return url, "fail", None
        os.replace(tmp, dest)
        return url, "ok", dest
    except requests.RequestException:
        if os.path.exists(dest + ".part"):
            os.remove(dest + ".part")
        return url, "fail", None

def phase_pdfs():
    """Phase 4 : telecharge tous les PDFs (8 threads, fichiers volumineux).

    Reutilise pdf_urls.txt s'il existe (evite de re-scanner le site), sinon
    lance discover_pdf_urls(). Les echecs vont dans failed_pdfs.txt.
    """
    if os.path.exists(PDF_URLS_FILE) and os.path.getsize(PDF_URLS_FILE) > 0:
        urls = set(open(PDF_URLS_FILE, encoding="utf-8").read().split())
    else:
        urls = discover_pdf_urls()
    os.makedirs(PDF_DIR, exist_ok=True)
    stats = {"ok": 0, "exists": 0, "fail": 0}
    with open(PDF_FAIL_FILE, "a", encoding="utf-8") as ferr, \
         ThreadPoolExecutor(max_workers=8) as ex:
        for i, (url, status, dest) in enumerate(ex.map(download_pdf, sorted(urls)), 1):
            stats[status] += 1
            if status == "fail":
                ferr.write(url + "\n")
                ferr.flush()
            if i % 25 == 0:
                print(f"[pdfs] {i}/{len(urls)} ({dict(stats)})", flush=True)
    print(f"[pdfs] done: {dict(stats)} -> {PDF_DIR}", flush=True)
    return stats

def ocr_backend():
    """Choisit le moteur OCR disponible, et retourne une fonction img -> texte.

    Ordre de preference :
      1. Tesseract (via pytesseract) si le binaire est present : rapide et
         precise sur les documents imprimes ; langues "tur+eng", avec repli
         sur "eng" si le pack turc manque sur la machine.
      2. EasyOCR sinon : installation pure pip (torch + modeles ONNX), mais
         lent sur CPU (~10-20 s par page). Le Reader est initialise une
         seule fois (le premier appel telecharge les modeles, ~100 Mo).
    Retourne None si aucun moteur n'est disponible.
    """
    if pytesseract is not None and shutil.which("tesseract"):
        def tess(img):
            """OCR d'une image via Tesseract, avec repli sur l'anglais seul."""
            try:
                return pytesseract.image_to_string(img, lang=OCR_LANGS_TESS)
            except pytesseract.TesseractError:
                return pytesseract.image_to_string(img, lang="eng")
        return tess
    if easyocr is not None:
        print("[pdftxt] OCR: EasyOCR (lent sur CPU ; tesseract conseille)", flush=True)
        reader = easyocr.Reader(OCR_LANGS_EASY, gpu=False, verbose=False)
        def easy(img):
            """OCR d'une image via EasyOCR, paragraphes reunis par saut de ligne."""
            return "\n".join(reader.readtext(np.array(img), detail=0, paragraph=True))
        return easy
    return None

def render_pages(path, dpi=OCR_DPI):
    """Rastérise un PDF page par page (generateur d'images PIL).

    Utilise pypdfium2 (portage pip de PDFium, sans dependance systeme) ;
    dpi=150 est un bon compromis qualite/vitesse pour l'OCR de documents.
    """
    doc = pdfium.PdfDocument(path)
    for page in doc:
        yield page.render(scale=dpi / 72).to_pil()

def load_ocr_cache():
    """Charge ocr_cache.jsonl -> {nom de fichier: texte OCR deja calcule}."""
    cache = {}
    if os.path.exists(OCR_CACHE_FILE):
        with open(OCR_CACHE_FILE, encoding="utf-8") as f:
            for line in f:
                try:
                    rec = json.loads(line)
                    cache[rec["file"]] = rec["text"]
                except Exception:
                    pass
    return cache

def ocr_pdf(path, ocr, cache):
    """OCR complet d'un PDF, avec cache persistant.

    Rastérise chaque page (render_pages), l'envoie au moteur OCR et concatene
    les pages. Le resultat final est ajoute a ocr_cache.jsonl et flushe
    immediatement : si le processus est interrompu au milieu d'un PDF de 139
    pages, le travail deja fait est conserve pour la relance. Retourne None
    en cas d'erreur (PDF corrompu...).
    """
    name = os.path.basename(path)
    if name in cache:
        return cache[name]
    try:
        parts = []
        for i, img in enumerate(render_pages(path), 1):
            parts.append(ocr(img))
            if i % 20 == 0:
                print(f"[pdftxt]   {name}: {i} pages OCR...", flush=True)
            if OCR_MAX_PAGES and i >= OCR_MAX_PAGES:
                print(f"[pdftxt]   {name}: limite OCR_MAX_PAGES={OCR_MAX_PAGES} "
                      "atteinte (le reste du PDF est ignore)", flush=True)
                break
    except Exception as exc:
        print(f"[pdftxt] OCR erreur sur {name}: {exc}", flush=True)
        return None
    text = re.sub(r"\n{3,}", "\n\n", "\n".join(parts)).strip()
    cache[name] = text
    with open(OCR_CACHE_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps({"file": name, "text": text}, ensure_ascii=False) + "\n")
    return text

def phase_pdf_txt():
    """Phase 5 : convertit les PDFs telecharges en texte, avec repli OCR.

    Pour chaque PDF du dossier pdfs/ :
      1. extraction "native" via pypdf (couche texte integree) ;
      2. si le texte natif est trop pauvre (moins de ~50 caracteres par page,
         typique d'un document scanne) -> OCR de secours (ocr_pdf, avec cache).
    Chaque document retenu est marque de sa source ("pypdf" ou "OCR") dans
    l'en-tete du bloc. Les textes normalises (espaces, sauts de ligne) vont
    tous dans un unique fichier texte. Necessite pypdf ; l'OCR requiert en
    plus pypdfium2 + (pytesseract+tesseract ou easyocr) + pillow.
    """
    if PdfReader is None or pdfium is None:
        print("[pdftxt] manquant: pip install pypdf pypdfium2 pillow", flush=True)
        return
    ocr = ocr_backend()
    if ocr is None:
        print("[pdftxt] pas de moteur OCR (tesseract absent, easyocr absent) :"
              " les PDFs scannes seront ignores", flush=True)
    pdfs = sorted(os.listdir(PDF_DIR)) if os.path.isdir(PDF_DIR) else []
    cache = load_ocr_cache()
    n, n_ocr, failed = 0, 0, 0
    with open(PDF_TXT_FILE, "w", encoding="utf-8") as f:
        f.write("DOCUMENTS PDF DU SITE https://www.iletisim.gov.tr\n")
        f.write("=" * 80 + "\n\n")
        for idx, name in enumerate(pdfs, 1):
            path = os.path.join(PDF_DIR, name)
            try:
                reader = PdfReader(path)
                n_pages = len(reader.pages)
            except Exception:
                print(f"[pdftxt] ({idx}/{len(pdfs)}) {name} : ILLISIBLE", flush=True)
                failed += 1
                continue
            print(f"[pdftxt] ({idx}/{len(pdfs)}) {name} ({n_pages} pages)", flush=True)
            try:
                text = "\n".join((page.extract_text() or "") for page in reader.pages)
                text = re.sub(r"[ \t]+", " ", text.replace("\u00a0", " "))
                text = re.sub(r"\n{3,}", "\n\n", text).strip()
                source = "pypdf"
            except Exception:
                failed += 1
                continue
            if len(text) < OCR_MIN_CHARS_PER_PAGE * max(1, n_pages):
                if ocr is None:
                    print("   -> scan sans couche texte, OCR impossible (moteur absent), ignore", flush=True)
                    continue
                print(f"   -> scan sans couche texte, OCR en cours...", flush=True)
                ocr_text = ocr_pdf(path, ocr, cache)
                if ocr_text is None:
                    failed += 1
                    continue
                text = re.sub(r"[ \t]+", " ", ocr_text.replace("\u00a0", " "))
                source = "OCR"
                n_ocr += 1
            if not text:
                continue
            n += 1
            f.write("=" * 80 + "\n")
            f.write(f"FICHIER : {name}\n")
            f.write(f"SOURCE  : {source}\n")
            f.write("-" * 80 + "\n")
            f.write(text + "\n\n")
    size = os.path.getsize(PDF_TXT_FILE)
    print(f"[pdftxt] {n} pdfs extraits ({n_ocr} via OCR, {failed} en echec)"
          f" -> {PDF_TXT_FILE} ({size / 1e6:.1f} MB)", flush=True)

def html_to_text(el):
    """Convertit un element HTML en texte brut lisible.

    <br> devient un saut de ligne ; chaque balise de bloc (p, div, li, table...)
    recoit un "\n" en fin pour separer les paragraphs ; ensuite get_text()
    recupere tout le texte. Puis nettoyage :
      - espaces insecables -> espaces simples ;
      - espaces multiples/tabs compacts, lignes trimmees ;
      - les sauts de ligne consecutifs reduction a un seul blanc
        (les lignes vides superflues sont supprimees).
    """
    for br in el.find_all("br"):
        br.replace_with("\n")
    for tag in el.find_all(["p", "div", "li", "ul", "ol", "tr", "h1", "h2", "h3", "h4", "h5", "blockquote", "table"]):
        tag.append("\n")
    text = el.get_text()
    text = text.replace("\u00a0", " ")
    lines = [re.sub(r"[ \t]+", " ", ln).strip() for ln in text.splitlines()]
    out, blank = [], 0
    for ln in lines:
        if ln:
            out.append(ln)
            blank = 0
        else:
            blank += 1
            if blank == 1:
                out.append("")
    return "\n".join(out).strip()

# Mois textuels rencontres sur le site (turc et anglais), pour la
# normalisation des dates.
MOIS_TR = {"ocak": 1, "şubat": 2, "mart": 3, "nisan": 4, "mayıs": 5,
           "haziran": 6, "temmuz": 7, "ağustos": 8, "eylül": 9, "ekim": 10,
           "kasım": 11, "aralık": 12}
MOIS_EN = {"january": 1, "february": 2, "march": 3, "april": 4, "may": 5,
           "june": 6, "july": 7, "august": 8, "september": 9, "october": 10,
           "november": 11, "december": 12}

def parse_date(brut):
    """Normalise une date affichee sur le site vers le format ISO 8601
    (AAAA-MM-JJ), exploitable pour trier, filtrer et grouper.

    Formats reconnus (le site est incoherent selon les rubriques) :
      - "JJ MM AAAA" / "JJ.MM.AAAA" / "JJ/MM/AAAA"  (numerique, jour d'abord)
      - "AAAA-MM-JJ" / "AAAA.MM.JJ" / "AAAA/MM/JJ"  (deja ISO ou annee d'abord)
      - "22 Kasım 2019", "22 KASIM 2019"            (mois turc)
      - "November 22, 2019", "22 November 2019"     (mois anglais)
    Retourne "AAAA-MM-JJ", ou "" si aucune date valide n'est trouvee
    (un mois > 12 ou un jour > 31 est rejete, pas interprete de travers).
    """
    if not brut:
        return ""
    texte = str(brut).lower().strip()
    # 1) mois textuels turcs : "22 kasım 2019"
    m = re.search(r"\b(\d{1,2})\s+([a-zçğıöşü]+)\s+(\d{4})\b", texte)
    if m and m.group(2) in MOIS_TR:
        mois, jour, annee = MOIS_TR[m.group(2)], int(m.group(1)), int(m.group(3))
        if 1 <= mois <= 12 and 1 <= jour <= 31:
            return f"{annee:04d}-{mois:02d}-{jour:02d}"
    # 2) mois textuels anglais : "november 22, 2019" puis "22 november 2019"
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
    # 3) annee d'abord : "2019-11-22" et variantes
    m = re.search(r"\b(\d{4})[-./ ](\d{1,2})[-./ ](\d{1,2})\b", texte)
    if m:
        annee, mois, jour = int(m.group(1)), int(m.group(2)), int(m.group(3))
        if 1 <= mois <= 12 and 1 <= jour <= 31:
            return f"{annee:04d}-{mois:02d}-{jour:02d}"
    # 4) jour d'abord (format dominant du site, separateurs quelconques) :
    #    "22 11 2019", "22.11.2019", "22/11/2019"
    m = re.search(r"\b(\d{1,2})[-./ ](\d{1,2})[-./ ](\d{4})\b", texte)
    if m:
        jour, mois, annee = int(m.group(1)), int(m.group(2)), int(m.group(3))
        if 1 <= mois <= 12 and 1 <= jour <= 31:
            return f"{annee:04d}-{mois:02d}-{jour:02d}"
    return ""

def date_depuis_texte(texte, fenetre=800):
    """Retrouve une date dans le DEBUT d'un texte (PDF, qui n'a pas de
    balise meta). Les bulletins de desinformation et reglements affichent
    presque tous leur date en tete ; on cherche dans les `fenetre` premiers
    caracteres pour eviter les faux positifs du corps. Retourne "AAAA-MM-JJ"
    ou "" (relie a parse_date, donc memes formats reconnus)."""
    if not texte:
        return ""
    return parse_date(texte[:fenetre])

def parse_article(url, html):
    """Extrait les metadonnees et le corps d'une page d'article.

    - titre : h2.page-title (visible en haut de l'article), sinon le h1
      (en pratique cache en d-none sur ce site) ;
    - date  : li.entry__meta-date (format "JJ MM AAAA" tel qu'affiche) ;
    - texte : tous les div dont l'id commence par "content_original"
      (tr_TR pour le turc, en_US pour l'anglais) reunis. C'est le conteneur
      du corps d'article, ce qui exclut menus, barres laterales et pied de page.

    Retourne un dict {url, title, date, date_iso, text} : "text" vide
    signale une page sans corps (statut "empty" dans phase_scrape).
    "date" est la chaine telle qu'affichee sur le site, "date_iso" sa
    normalisation AAAA-MM-JJ (voir parse_date) — c'est elle qu'on met dans
    le corpus CSV.
    """
    soup = BeautifulSoup(html, "html.parser")
    title = ""
    t = soup.select_one("h2.page-title") or soup.select_one("h1.thumb-entry-title") or soup.select_one("h1")
    if t:
        title = t.get_text(" ", strip=True)
    date = ""
    d = soup.select_one("li.entry__meta-date")
    if d:
        date = re.sub(r"\s+", " ", d.get_text(" ", strip=True))
    body_parts = []
    for div in soup.select("div[id^='content_original']"):
        body_parts.append(html_to_text(div))
    body = "\n\n".join(p for p in body_parts if p)
    return {"url": url, "title": title, "date": date,
            "date_iso": parse_date(date), "text": body}

def phase_scrape(urls):
    """Phase 2 : telecharge et parse chaque article (20 threads).

    - Relit articles.jsonl pour connaitre les URLs deja traitees (reprise) ;
    - chaque article est ajoute en JSON (une ligne = un article) et flushe
      immediatement : un plantage en cours de route ne perd rien ;
    - les echecs (reseau) et pages vides sont journalises dans failed.txt
      avec un marqueur "[empty]" pour les seconds ;
    - une barre de progression est affichee toutes les 500 articles.
    """
    if not urls:
        print("[scrape] ERREUR: aucune URL d'article a traiter.", flush=True)
        print("  Cause probable : article_urls.txt absent ou vide (discover "
              "rate precedemment), ou mode lance sans discover.", flush=True)
        print("  Correction : supprimez article_urls.txt s'il est vide puis "
              "lancez 'python3 scrape.py discover'. Diagnostic : 'python3 "
              "scrape.py doctor'.", flush=True)
        return
    done = set()
    if os.path.exists(DATA_FILE):
        with open(DATA_FILE, encoding="utf-8") as f:
            for line in f:
                try:
                    done.add(json.loads(line)["url"])
                except Exception:
                    pass
    todo = [u for u in urls if u not in done]
    print(f"[scrape] {len(todo)} to fetch ({len(done)} already done)", flush=True)
    lock = threading.Lock()
    stats = {"ok": 0, "empty": 0, "fail": 0, "empty_urls": [], "fail_urls": []}

    def work(url):
        """Telecharge + parse un article ; retourne (url, statut, enregistrement)."""
        html = fetch(url)
        if html is None:
            return url, "fail", None
        rec = parse_article(url, html)
        status = "ok" if rec["text"] else "empty"
        return url, status, rec

    with open(DATA_FILE, "a", encoding="utf-8") as out, \
         open(FAIL_FILE, "a", encoding="utf-8") as ferr, \
         ThreadPoolExecutor(max_workers=20) as ex:
        futures = [ex.submit(work, u) for u in todo]
        for i, fut in enumerate(as_completed(futures), 1):
            url, status, rec = fut.result()
            with lock:
                if status == "fail":
                    stats["fail"] += 1
                    stats["fail_urls"].append(url)
                    ferr.write(url + "\n")
                    ferr.flush()
                else:
                    stats[status] += 1
                    if status == "empty":
                        stats["empty_urls"].append(url)
                        ferr.write(url + " [empty]\n")
                        ferr.flush()
                    out.write(json.dumps(rec, ensure_ascii=False) + "\n")
                    out.flush()
            if i % 500 == 0:
                print(f"[scrape] {i}/{len(todo)} (ok={stats['ok']} empty={stats['empty']} fail={stats['fail']})", flush=True)
    print(f"[scrape] done: ok={stats['ok']} empty={stats['empty']} fail={stats['fail']}", flush=True)
    return stats

def load_article_records():
    """Relit articles.jsonl et retourne les articles triés (avec texte seulement).

    Tri commun aux sorties CSV et TXT : rubrique (partie de l'URL avant
    /detay/), puis date, puis titre. Les lignes JSON corrompues sont ignorees.
    """
    recs = []
    with open(DATA_FILE, encoding="utf-8") as f:
        for line in f:
            try:
                r = json.loads(line)
            except Exception:
                continue
            if r.get("text"):
                recs.append(r)
    def sort_key(r):
        """Cle de tri : rubrique (partie avant /detay/), puis date, puis titre."""
        return (r["url"].split("/detay/")[0], r["date"], r["title"])
    recs.sort(key=sort_key)
    return recs

def _pdf_local_name(url):
    """Nom local d'un PDF telecharge (meme regle que download_pdf) :
    derniere composante de l'URL, caracteres non [A-Za-z0-9._-] -> '_',
    tronque a 120 caracteres, suffixe .pdf garanti."""
    name = re.sub(r"[^A-Za-z0-9._-]", "_",
                  url.split("/uploads/")[-1].split("/dosyalar/")[-1])[-LIEN_MAX:]
    if not name.lower().endswith(".pdf"):
        name += ".pdf"
    return name

def phase_write_csv():
    """Phase 3 : assemble articles + PDFs en un CORPUS unique CSV.

    Colonnes : type, titre, date, lien, contenu ; type vaut "article" ou
    "pdf" (un seul fichier pour toute l'analyse de texte). La colonne date
    est au format ISO AAAA-MM-JJ : normalisee par parse_date() pour les
    articles, retrouvee dans le debut du texte par date_depuis_texte()
    pour les PDFs ("" si introuvable).

    Lignes 'article' d'abord (triees rubrique/date/titre), puis lignes
    'pdf' construites en decomposant iletisim_gov_tr_pdfs.txt (produit par
    la phase pdftxt), qui contient un bloc par document :
        =====... (80 '=')  /  FICHIER : <nom local>  /  SOURCE : pypdf|OCR
        -----... (80 '-')  /  <texte>

    Le lien d'un PDF est reconstruit depuis pdf_urls.txt en appliquant a
    chaque URL la meme transformation de nom que download_pdf().

    Le corps d'article contient des sauts de ligne : le module csv les
    protege par des guillemets doubles, conformement au format RFC 4180
    (lisible par pandas, Excel, etc.). Encodage utf-8-sig (BOM) pour que
    Excel affiche correctement les caracteres turcs. Ecriture atomique
    (.part + os.replace). Toujours regenerable depuis articles.jsonl.
    """
    recs = load_article_records()
    url_by_local = {}
    if os.path.exists(PDF_URLS_FILE):
        with open(PDF_URLS_FILE, encoding="utf-8", errors="ignore") as fh:
            for line in fh:
                url = line.strip()
                if url:
                    url_by_local[_pdf_local_name(url).lower()] = url
    tmp = CORPUS_FILE + ".part"
    with open(tmp, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(["type", "titre", "date", "lien", "contenu"])
        for r in recs:
            # date ISO : preferee si presente (articles recents), sinon
            # normalisation a la volee du format brut (anciens enregistrements)
            date = r.get("date_iso") or parse_date(r.get("date", ""))
            w.writerow(["article", r["title"], date, r["url"], r["text"]])
        n_pdf = 0
        if os.path.exists(PDF_TXT_FILE):
            with open(PDF_TXT_FILE, encoding="utf-8") as fh:
                contenu = fh.read()
            # decomposition des blocs "FICHIER : ..." du fichier pdftxt
            for bloc in re.split(r"^={80}\s*$", contenu, flags=re.M):
                entete = re.match(r"\s*FICHIER : (.+?)\n", bloc)
                if not entete:
                    continue
                name = entete.group(1).strip()
                texte = bloc.split("-" * 80 + "\n", 1)[-1].strip()
                if not texte:
                    continue
                lien = url_by_local.get(name.lower(), "")[:LIEN_MAX]
                titre = os.path.splitext(name)[0][:LIEN_MAX]
                w.writerow(["pdf", titre, date_depuis_texte(texte), lien, texte])
                n_pdf += 1
    os.replace(tmp, CORPUS_FILE)
    size = os.path.getsize(CORPUS_FILE)
    print(f"[csv] corpus : {len(recs)} articles + {n_pdf} pdf -> "
          f"{CORPUS_FILE} ({size/1e6:.1f} MB)", flush=True)

def _old_phase_write_csv():
    """(conserve pour reference) ancien CSV articles seuls."""
    recs = load_article_records()
    with open(CSV_FILE, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(["titre", "date", "lien", "contenu"])
        for r in recs:
            w.writerow([r["title"], r["date"], r["url"], r["text"]])
    size = os.path.getsize(CSV_FILE)
    print(f"[csv] {len(recs)} articles -> {CSV_FILE} ({size/1e6:.1f} MB)", flush=True)

def phase_write_txt():
    """Phase optionnelle : variante fichier texte lisible.

    Meme donnees que le CSV, mais en blocs lisibles : URL / DATE / TITRE en
    en-tete, puis le texte brut, separe par des lignes de "=". Regenerable
    depuis articles.jsonl.
    """
    recs = load_article_records()
    with open(TXT_FILE, "w", encoding="utf-8") as f:
        f.write("ARTICLES DU SITE https://www.iletisim.gov.tr\n")
        f.write(f"Nombre d'articles : {len(recs)}\n")
        f.write("=" * 80 + "\n\n")
        for r in recs:
            f.write("=" * 80 + "\n")
            f.write(f"URL   : {r['url']}\n")
            f.write(f"DATE  : {r['date']}\n")
            f.write(f"TITRE : {r['title']}\n")
            f.write("-" * 80 + "\n")
            f.write(r["text"] + "\n\n")
    size = os.path.getsize(TXT_FILE)
    print(f"[txt] {len(recs)} articles -> {TXT_FILE} ({size/1e6:.1f} MB)", flush=True)

# ------------------------------------------------- Wayback Machine (trous)
def canonical_url(u):
    """Normalise une URL d'article pour dedoublonner entre sources.

    La Wayback Machine restitue des variantes (http vs https, avec/sans
    'www.', slash final) du meme article : on ramene tout a la forme
    https://www.iletisim.gov.tr/<chemin> utilisee par le site lui-meme,
    sinon phase_scrape ne reconnaitrait pas les articles deja collectes.
    """
    u = str(u).strip().split("#")[0]
    u = re.sub(r"^http://", "https://", u)
    u = re.sub(r"^https?://iletisim\.gov\.tr", "https://www.iletisim.gov.tr", u)
    return u.rstrip("/")

def discover_urls_wayback():
    """Enumere les URL d'articles connues de la Wayback Machine (CDX API).

    POURQUOI : les listings pagines du site ont un "trou" — une bande
    d'offsets (ex. haberler P1000..P10999) renvoie des pages sans article,
    alors que les pages d'article elles-memes existent toujours (verifie :
    HTTP 200 avec date). Consequence : la periode ~11/2022..01/2024 est
    absente des listings, donc invisible pour phase_discover. La Wayback
    Machine a en revanche archive ces URL : la CDX API les restitue.

    Pour chaque rubrique, on interroge :
        web.archive.org/cdx/search/cdx?url=iletisim.gov.tr<rubs>/detay/&
        matchType=prefix&collapse=urlkey&fl=original
    avec reessais (l'archive renvoie souvent des 503 transitoires).

    Retourne un set d'URL canonisees ; ecrit aussi article_urls_wayback.txt.
    """
    urls = set()
    for section in SECTIONS:
        api = (f"https://web.archive.org/cdx/search/cdx"
               f"?url=iletisim.gov.tr{section}/detay/&matchType=prefix"
               f"&collapse=urlkey&fl=original&limit=200000")
        got = None
        for attempt in range(5):
            try:
                r = session().get(api, timeout=120)
                if r.status_code == 200:
                    got = r.text
                    break
            except requests.RequestException:
                pass
            time.sleep(5 * (attempt + 1))     # 503 transitoires frequents
        if got is None:
            print(f"[wayback] ECHEC CDX pour {section} (relancez le mode)",
                  flush=True)
            continue
        n0 = len(urls)
        for line in got.splitlines():
            u = canonical_url(line)
            if (u.startswith("https://www.iletisim.gov.tr") and "/detay/" in u):
                urls.add(u)
        print(f"[wayback] {section} : {len(urls) - n0} urls", flush=True)
    with open(WAYBACK_URLS_FILE, "w", encoding="utf-8") as f:
        f.write("\n".join(sorted(urls)))
    print(f"[wayback] TOTAL {len(urls)} urls -> {WAYBACK_URLS_FILE}", flush=True)
    return urls

def phase_wayback():
    """Mode 'wayback' : comble les trous des listings via la Wayback Machine.

    1. enumere les URL connues de l'archive (discover_urls_wayback) ;
    2. les passe a phase_scrape TELLES QUELLES : la reprise sur incident
       fait que seules les URL absentes d'articles.jsonl sont telechargees
       (les articles deja collectes sont sautes en quelques secondes) ;
    3. le corpus CSV est ensuite regenere.
    """
    if os.path.exists(WAYBACK_URLS_FILE) and os.path.getsize(WAYBACK_URLS_FILE) > 0:
        urls = {canonical_url(u) for u in
                open(WAYBACK_URLS_FILE, encoding="utf-8").read().split()}
        print(f"[wayback] {len(urls)} urls lues de {WAYBACK_URLS_FILE}", flush=True)
    else:
        urls = discover_urls_wayback()
    phase_scrape(urls)
    phase_write_csv()

def phase_doctor():
    """Diagnostic : teste chaque brique du pipeline et affiche ou ca casse.

    Verifie successivement : versions de python et des bibliotheques, acces
    reseau au site (fetch), contenu de la page de listing (liens /detay/ vus
    par regex ET par BeautifulSoup), pagination, puis l'etat des fichiers de
    travail locaux (article_urls.txt, articles.jsonl, pdf_urls.txt). C'est le
    premier reflexe quand une phase ne trouve rien.
    """
    print(f"[doctor] python {sys.version.split()[0]}", flush=True)
    for mod in ("requests", "bs4", "numpy", "pypdf", "pypdfium2", "PIL"):
        try:
            m = __import__(mod)
            print(f"[doctor] {mod}: OK ({getattr(m, '__version__', '?')})", flush=True)
        except ImportError as exc:
            print(f"[doctor] {mod}: MANQUANT ({exc})", flush=True)
    print(f"[doctor] tesseract: {'OK' if shutil.which('tesseract') else 'absent'} ; "
          f"easyocr: {'present' if easyocr is not None else 'absent'}", flush=True)
    h = fetch(BASE + "/turkce/haberler")
    if h is None:
        print("[doctor] ECHEC du telechargement du site (reseau, proxy, SSL, "
              "blocage IP ?) : c'est la cause de tous les 0 resultats.", flush=True)
        return
    print(f"[doctor] page listing recuperee: {len(h)} caracteres", flush=True)
    rx = set(re.findall(r'href="([^"]*/detay/[^"]*)"', h))
    print(f"[doctor] liens /detay/ vus par regex : {len(rx)}", flush=True)
    bs = extract_links(h, "/turkce/haberler")
    print(f"[doctor] liens /detay/ vus par le script (bs4+repli) : {len(bs)}", flush=True)
    pag = set(re.findall(re.escape(BASE + "/turkce/haberler") + r"/P(\d+)", h))
    print(f"[doctor] offsets de pagination vus : {sorted(pag) or 'AUCUN'}", flush=True)
    if not rx:
        sample_path = os.path.join(OUT_DIR, "debug_doctor.html")
        with open(sample_path, "w", encoding="utf-8") as f:
            f.write(h)
        print(f"[doctor] la page ne contient aucun lien /detay/ (page de "
              f"consentement, anti-bot, variante regionale ?) ; HTML sauvegarde "
              f"-> {sample_path}", flush=True)
    for path, label in ((URLS_FILE, "URLs d'articles"), (DATA_FILE, "articles "
                        "scrapes"), (PDF_URLS_FILE, "URLs de PDFs")):
        if os.path.exists(path):
            with open(path, encoding="utf-8", errors="ignore") as f:
                cnt = sum(1 for line in f if line.strip())
            print(f"[doctor] {label} ({os.path.basename(path)}): {cnt}", flush=True)
        else:
            print(f"[doctor] {label} ({os.path.basename(path)}): absent", flush=True)

def main():
    """Point d'entree : selectionne les phases a executer selon l'argument.

    Modes :
      all      (defaut) : discover + scrape + csv + pdfs + pdftxt
      discover : enumeration des URLs d'articles uniquement
      scrape   : telechargement des articles (utilise article_urls.txt existant)
      csv      : generation du CORPUS unique (type, titre, date ISO, lien,
                 contenu) a partir d'articles.jsonl et de iletisim_gov_tr_pdfs.txt
      txt      : variante fichier texte lisible (optionnelle)
      pdfs     : decouverte + telechargement des PDFs
      pdftxt   : extraction texte des PDFs deja telecharges, avec OCR
                 automatique de secours pour les documents scannes
      doctor   : diagnostic (reseau, librairies, fichiers de travail)
      wayback  : comble les trous des listings (periode ~11/2022..01/2024)
                 en recuperant les URL d'articles archivees par la Wayback
                 Machine puis en les telechargeant sur le site en direct
    """
    mode = sys.argv[1] if len(sys.argv) > 1 else "all"
    urls = set()
    if mode in ("all", "discover", "scrape"):
        if mode == "discover":
            urls = phase_discover()
        elif os.path.exists(URLS_FILE):
            urls = set(open(URLS_FILE, encoding="utf-8").read().split())
    if mode in ("all", "scrape"):
        phase_scrape(urls)
    if mode in ("all", "csv"):
        phase_write_csv()
    if mode == "txt":
        phase_write_txt()
    if mode in ("all", "pdfs"):
        phase_pdfs()
    if mode in ("all", "pdftxt"):
        phase_pdf_txt()
    if mode == "wayback":
        phase_wayback()
    if mode == "doctor":
        phase_doctor()

if __name__ == "__main__":
    main()