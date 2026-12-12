# Réponses rédigées · agbahoungba.joseph

Répondez sous chaque question, en quelques lignes. Ne modifiez pas les titres.

## A-1 · Recherche FHIR

Écrivez la requête de recherche FHIR (la ligne `GET ...`) qui renverrait, sur un serveur FHIR R4, les
DocumentReference du patient **P0114**, de type LOINC **34111-5**
(Compte rendu de passage aux urgences), datés du **2026-12-01** ou après, du plus récent au plus ancien,
par pages de 20.

Réponse : GET /DocumentReference?patient=P0114&type=http://loinc.org|34111-5&date=ge2026-12-01&_sort=-date&_count=20

## A-2 · Deux documents de vos exports

Que deviennent les documents **CR16862** et **CR95320** dans votre traitement, et pourquoi ?
Citez pour chacun la règle du sujet (R1 à R6) et ce que vous avez observé dans la ressource.

Réponse : CR95320 : d'abord valide (export du 02/12, status = current, patient P0132), il sort des comptes rendus en vigueur le 04/12 (règle R6), car CR61284 contient un relatesTo de code replaces qui le désigne.

CR16862 : rejeté avec le motif texte_absent (règle R4). Dans l'export du 04/12, sa liste content est vide ([]) : il n'y a donc aucune pièce jointe, même si son status est current.

## B-1 · Prévoir les exécutions

Votre DAG vient d'être créé, il est en pause. Vous l'activez le **mercredi 2 décembre 2026 à 10 h 00**
(heure de Paris). Quelles exécutions le scheduler lance-t-il aussitôt ? Donnez leur `logical_date` et le jour d'export
que chacune traite. Quand aura lieu l'exécution suivante ?

Réponse : Le scheduler lance aussitôt deux exécutions, l'une après l'autre : logical_date 01/12 à 05 h 45 (export du 30/11) et 02/12 à 05 h 45 (export du 01/12). La suivante aura lieu le 03/12 à 05 h 45 (export du 02/12)

## B-2 · Rejouer un jour

Vous avez rejoué l'export du **mercredi 2 décembre** après les cinq jours. Qu'est-ce qui aurait pu changer
dans l'index, et comment votre tâche `indexer` l'évite-t-elle ? Pourquoi les exécutions ne doivent-elles pas tourner
en parallèle ?

Réponse : Rejouer le 2 décembre aurait pu réintroduire dans l'index des documents remplacés les jours suivants, ou créer des doublons. indexer l'évite en utilisant l'identifiant du document comme _id et en excluant puis supprimant les documents remplacés connus. Après le rejeu, l'index contient toujours 419 documents. Les exécutions ne doivent pas tourner en parallèle, car un remplacement pourrait être traité avant l'original, qui resterait alors dans l'index 
 
## C-1 · Lire les résultats

(a) Votre analyseur `fr_medical` transforme « L'exacerbation de la bronchopneumopathie a été traitée » en une liste de termes (clé `analyse` de
`rendu/reponses.json`). Expliquez ce qui est arrivé à chaque mot, filtre par filtre.
(b) Expliquez l'écart entre `q4_brut` et `q4_fr`, puis pourquoi `q1` est plus grand que `q2`.

Réponse : (a) : L'élision retire L', les minuscules uniformisent la casse, les mots vides suppriment de et la, asciifolding retire les accents (été → ete), puis la racinisation donne exacerb, bronchopneumopath et trait. a et ete sont conservés.
(b) q4_brut = 30, q4_fr = 237 : cr_brut ne trouve que les textes contenant « AVC ». Dans cr_avc, les synonymes cherchent aussi « accident vasculaire cérébral » et « infarctus cérébral ».
q1 = 148 > q2 = 36 : match accepte au moins un des mots (un « accident » quelconque suffit), alors que match_phrase exige les trois, côte à côte et dans l'ordre.


## D-1 · Regard critique

(a) Donnez l'identifiant d'un compte rendu de votre corpus que la recherche par mot-clé compte à tort, et recopiez la
phrase en cause. (b) Donnez-en un que EDS-NLP classe mal, si vous en trouvez un, et dites pourquoi.
(c) En cinq lignes : que vérifieriez-vous avant d'utiliser cette cohorte dans une étude, et quelles précautions
imposeraient des données de santé réelles ?

Réponse :(a) Le mot-clé compte CR13797 à tort. Le compte rendu dit « Absence d'accident vasculaire cérébral » : la maladie est bien écrite, mais justement pour dire que le patient ne l'a pas.

(b) EDS-NLP se trompe sur CR35087 : il le classe comme affirmé alors que le médecin répond non. La phrase est « Infarctus cérébral à éliminer ». On voit que le médecin a un doute et veut vérifier, mais l'outil n'a pas compris cette tournure.

(c) Avant d'utiliser cette cohorte, je ferais relire plus de 40 comptes rendus, idéalement par deux médecins.
Je regarderais de près les erreurs, surtout les phrases qui expriment un doute.
Je chercherais aussi pourquoi 18 patients sur 46 n'ont aucun diagnostic codé.
Avec de vraies données, il faudrait respecter le RGPD et les règles de la CNIL, informer les patients et pseudonymiser.
Les données devraient être hébergées de façon sécurisée, avec des accès limités et tracés.
