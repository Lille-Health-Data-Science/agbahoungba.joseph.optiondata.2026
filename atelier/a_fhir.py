"""Partie A · FHIR : lire les exports du jour et en tirer des comptes rendus propres.

Lancer :  python a_fhir.py            (affiche le bilan des cinq jours et l'enregistre dans rendu/reponses.json)
Ce fichier n'utilise que la bibliothèque standard : il est aussi importé par le DAG de la partie B.
"""
import base64
import json
from datetime import date

from commun import DONNEES, JOURS, enregistrer

# A7 : deux paramètres de VOTRE fiche MISSION.md
TYPE_SUIVI = '34111-5'        # le code LOINC du type de document à compter
SERVICE_SUIVI = 'Gériatrie'    # le service dont on veut l'âge moyen


def charger_patients() -> dict:
    """Référentiel des patients : {"P0001": {"sexe": "F" ou "M", "naissance": date(1950, 3, 12)}, ...}."""
    patients = {}
    for ligne in (DONNEES / "referentiel" / "Patient.ndjson").read_text(encoding="utf-8").splitlines():
        r = json.loads(ligne)
        patients[r["id"]] = {"sexe": "F" if r["gender"] == "female" else "M",
                             "naissance": date.fromisoformat(r["birthDate"])}
    return patients


def texte_du_document(ressource: dict):
    """Le texte du compte rendu (pièce jointe en base64, encodée en UTF-8), ou None s'il n'y en a pas."""
    contenu = ressource.get("content") or [{}]
    data = contenu[0].get("attachment", {}).get("data")
    if not data:
        return None
    texte = base64.b64decode(data).decode("utf-8")
    return texte if texte.strip() else None


def age_a_la_date(naissance: date, jour: date) -> int:
    """Âge en années révolues à la date du document."""
    pas_encore = (jour.month, jour.day) < (naissance.month, naissance.day)
    return jour.year - naissance.year - pas_encore


def aplatir(ressource: dict, patients: dict) -> dict:
    """Une DocumentReference valide → un dictionnaire à plat, prêt à indexer."""
    patient_id = ressource["subject"]["reference"].split("/")[-1]
    patient = patients[patient_id]
    jour = date.fromisoformat(ressource["date"][:10])
    remplace = None
    for lien in ressource.get("relatesTo", []):
        if lien.get("code") == "replaces":
            remplace = lien["target"]["reference"].split("/")[-1]
    return {
        "id": ressource["id"],
        "patient_id": patient_id,
        "service": ressource["context"]["practiceSetting"]["text"],
        "type_code": ressource["type"]["coding"][0]["code"],
        "date": ressource["date"],
        "age": age_a_la_date(patient["naissance"], jour),
        "sexe": patient["sexe"],
        "texte": texte_du_document(ressource),
        "remplace": remplace,
    }


def lire_jour(jour: str, patients: dict = None) -> dict:
    """Lit donnees/export/<jour>/DocumentReference.ndjson et applique les règles R1 à R5 du sujet."""
    patients = patients or charger_patients()
    documents, rejets, vus = [], [], set()
    c = {"lignes": 0, "json": 0, "annules": 0, "patient_inconnu": 0, "texte_absent": 0, "doublons": 0,
         "valides": 0, "remplacements": 0}
    fichier = DONNEES / "export" / jour / "DocumentReference.ndjson"
    for n, ligne in enumerate(fichier.read_text(encoding="utf-8").splitlines(), start=1):
        if not ligne.strip():
            continue
        c["lignes"] += 1
        try:                                                          # R1
            r = json.loads(ligne)
        except json.JSONDecodeError:
            c["json"] += 1
            rejets.append({"ligne": n, "id": None, "motif": "json"})
            continue
        if r.get("status") == "entered-in-error":                     # R2
            c["annules"] += 1
            continue
        if r["subject"]["reference"].split("/")[-1] not in patients:  # R3
            c["patient_inconnu"] += 1
            rejets.append({"ligne": n, "id": r["id"], "motif": "patient_inconnu"})
            continue
        if not texte_du_document(r):                                  # R4
            c["texte_absent"] += 1
            rejets.append({"ligne": n, "id": r["id"], "motif": "texte_absent"})
            continue
        if r["id"] in vus:                                            # R5
            c["doublons"] += 1
            continue
        vus.add(r["id"])
        d = aplatir(r, patients)
        documents.append(d)
        c["valides"] += 1
        if d["remplace"]:
            c["remplacements"] += 1
    return {"jour": jour, "documents": documents, "rejets": rejets, "compteurs": c}


def bilan():
    """Enchaîne les cinq jours, applique les remplacements (R6) et enregistre les réponses de la partie A."""
    patients = charger_patients()
    base = {}                                    # les documents en vigueur, par identifiant
    reponses = {"jours": {}}
    print(f"{'jour':<12}{'lignes':>7}{'json':>6}{'annulés':>8}{'pat. inc.':>10}{'sans texte':>11}{'doublons':>9}"
          f"{'valides':>8}{'rempl.':>7}{'en vigueur':>11}")
    remplaces = set()
    for jour in JOURS:
        resultat = lire_jour(jour, patients)
        for d in resultat["documents"]:                               # R6
            base[d["id"]] = d
            if d["remplace"]:
                remplaces.add(d["remplace"])
        for identifiant in remplaces:
            base.pop(identifiant, None)
        c = resultat["compteurs"]
        reponses["jours"][jour] = {**c, "en_vigueur": len(base)}
        print(f"{jour:<12}{c['lignes']:>7}{c['json']:>6}{c['annules']:>8}{c['patient_inconnu']:>10}"
              f"{c['texte_absent']:>11}{c['doublons']:>9}{c['valides']:>8}{c['remplacements']:>7}{len(base):>11}")
    finals = list(base.values())
    reponses["documents"] = len(finals)
    reponses["patients"] = len({d["patient_id"] for d in finals})
    reponses["age_moyen"] = round(sum(d["age"] for d in finals) / len(finals), 2)
    reponses["femmes"] = sum(d["sexe"] == "F" for d in finals)
    reponses["documents_du_type"] = sum(d["type_code"] == TYPE_SUIVI for d in finals)   # A7
    ages = [d["age"] for d in finals if d["service"] == SERVICE_SUIVI]
    reponses["age_moyen_du_service"] = round(sum(ages) / len(ages), 2)
    enregistrer("A", reponses)
    return finals


if __name__ == "__main__":
    bilan()
    