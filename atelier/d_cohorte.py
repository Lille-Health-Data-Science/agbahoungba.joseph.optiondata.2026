"""Partie D · EDS-NLP et cohorte : qui a vraiment la pathologie, et qui n'est pas codé ?

Lancer :  python d_cohorte.py
"""
import csv

from opensearchpy import helpers

from commun import DONNEES, INDEX_BRUT, REPRISE, client, enregistrer, lire_ndjson

SOURCE = "mes_donnees"        # mettre "reprise" si l'index brut vient de reprise/charger_reprise.py
# D1 : les paramètres de la fiche MISSION.md
PATHOLOGIE = "avc"
FORMES = ["accident vasculaire cérébral", "AVC", "infarctus cérébral"]
PREFIXES_CIM10 = ["I63", "I64"]
INDEX_FR = "cr_avc"
SERVICE = "Gériatrie"


def construire_nlp():
    """Le pipeline EDS-NLP : phrases, normalisation, repérage des formes, négation, famille, hypothèse."""
    import edsnlp
    import edsnlp.pipes as eds

    nlp = edsnlp.blank("eds")
    nlp.add_pipe(eds.sentences())
    nlp.add_pipe(eds.normalizer())
    nlp.add_pipe(eds.matcher(terms={PATHOLOGIE: FORMES}, attr="NORM"))
    nlp.add_pipe(eds.negation())
    nlp.add_pipe(eds.family())
    nlp.add_pipe(eds.hypothesis())
    return nlp


def statut(nlp, texte: str) -> str:
    """« affirme », « nie », « familial », « hypothese » ou « absent » (règle de priorité : voir le sujet)."""
    trouves = set()
    for ent in nlp(texte).ents:
        if ent._.negation:
            trouves.add("nie")
        elif ent._.family:
            trouves.add("familial")
        elif ent._.hypothesis:
            trouves.add("hypothese")
        else:
            trouves.add("affirme")
    for s in ["affirme", "nie", "familial", "hypothese"]:
        if s in trouves:
            return s
    return "absent"


def precision_rappel(predits, annotations):
    vrais_positifs = sum(predits[i] and annotations[i] for i in annotations)
    nb_predits = sum(predits[i] for i in annotations)
    nb_reels = sum(annotations.values())
    return (round(vrais_positifs / nb_predits, 3) if nb_predits else 0.0,
            round(vrais_positifs / nb_reels, 3) if nb_reels else 0.0)


def executer():
    os_ = client()
    documents = [h["_source"] for h in helpers.scan(os_, index=INDEX_BRUT, query={"query": {"match_all": {}}})]
    nlp = construire_nlp()
    statuts = {d["id"]: statut(nlp, d["texte"]) for d in documents}
    r = {"documents": len(documents)}
    r["statuts"] = {s: sum(v == s for v in statuts.values()) for s in ["affirme", "nie", "familial", "hypothese", "absent"]}

    # D4 : enrichir l'index
    actions = [{"_op_type": "update", "_index": INDEX_FR, "_id": i, "doc": {"statut": s}}
               for i, s in statuts.items()]
    helpers.bulk(os_, actions, chunk_size=200)
    os_.indices.refresh(index=INDEX_FR)
    r["affirmes_service"] = os_.count(index=INDEX_FR, body={"query": {"bool": {"filter": [
        {"term": {"statut": "affirme"}}, {"term": {"service": SERVICE}}]}}})["count"]

    # D5 : évaluer contre les 40 comptes rendus relus par un médecin
    base = REPRISE if SOURCE == "reprise" else DONNEES
    nom = f"annotations_{PATHOLOGIE}.csv" if SOURCE == "reprise" else "annotations.csv"
    with open(base / nom, encoding="utf-8") as f:
        annotations = {l["id"]: l["pathologie_presente"] == "oui" for l in csv.DictReader(f, delimiter=";")}
    mot_cle = {i: statuts[i] != "absent" for i in annotations}
    nlp_pred = {i: statuts[i] == "affirme" for i in annotations}
    r["mot_cle_precision"], r["mot_cle_rappel"] = precision_rappel(mot_cle, annotations)
    r["nlp_precision"], r["nlp_rappel"] = precision_rappel(nlp_pred, annotations)

    # D6 : la cohorte
    conditions = lire_ndjson(base / "referentiel" / "Condition.ndjson")
    affirmes = {d["patient_id"] for d in documents if statuts[d["id"]] == "affirme"}
    codes = set()
    for c in conditions:
        confirme = any(x.get("code") == "confirmed" for x in c.get("verificationStatus", {}).get("coding", []))
        patho = any(x.get("code", "").startswith(tuple(PREFIXES_CIM10)) for x in c.get("code", {}).get("coding", []))
        if confirme and patho:
            codes.add(c["subject"]["reference"].split("/")[-1])
    non_codes = affirmes - codes
    r["patients_affirmes"] = len(affirmes)
    r["patients_non_codes"] = len(non_codes)
    r["taux_non_codes"] = round(len(non_codes) / len(affirmes), 3) if affirmes else 0.0
    enregistrer("D", r)

    # Aide pour D-1 : les erreurs sur les documents annotés
    textes = {d["id"]: d["texte"] for d in documents}
    for i, vrai in annotations.items():
        if mot_cle[i] != vrai or nlp_pred[i] != vrai:
            print(f"\n{i} | médecin : {'oui' if vrai else 'non'} | statut NLP : {statuts[i]}\n{textes[i]}")


if __name__ == "__main__":
    executer()