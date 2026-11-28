# Framework Big Data : IPS des collèges (2016-2021)

**Auteurs** : INCE Toli (Membre A), ZINCK--DIASBLANCO Gaetan (Membre B), groupe Gr05

**Prérequis** : un compte Onyxia (instance Adaltas, https://onyxia.adm.adaltas.cloud), un service `vscode-pyspark` (Python et Spark 4.1 déjà installés), Git. Dépendances Python : `pip install -r src/requirements.txt` (pandas, pyarrow, s3fs, duckdb). Clés S3 : au début de chaque séance, Onyxia → Stockage de données → ⚙ → « Renouveler les jetons », copier le script « AWS CLI / shared profile » et le coller dans le terminal (il écrit `~/.aws/credentials`, hors du dépôt).

**Dataset** : Indices de position sociale des collèges (2016-2021), DEPP (ministère de l'Éducation nationale). URL : https://www.data.gouv.fr/datasets/63478da6e4e27dba6feacfa4 (fichier : https://www.data.gouv.fr/api/1/datasets/r/b63bd365-c589-48e4-b7d8-9e4f5db133c5). Licence Ouverte / Open Licence 2.0 (Etalab). Téléchargé le 23/11/2026. Taille : 4 366 834 octets (environ 4,4 Mo).

**Problématique** : L'IPS résume l'origine sociale des élèves d'un collège. Nous mesurons, pour chaque académie et chaque rentrée de 2016 à 2021, l'écart d'IPS moyen entre collèges privés sous contrat et collèges publics. Nous regardons si cet écart augmente ou diminue sur la période.

**Chemins S3** (bucket = namespace Onyxia ; chaque membre a le sien : `user-t-ince-ece` pour le Membre A, `user-g-zinck--diasblanco-ece` pour le Membre B ; exemple avec celui du Membre A) :
- brut : `s3://user-t-ince-ece/bigdata_project/raw/fr-en-ips_colleges.csv`
- traité : `s3://user-t-ince-ece/bigdata_project/processed/` (`ips_colleges_clean.parquet`, `ips_academie_secteur.parquet`, `ecart_public_prive.parquet`, `rapport_qualite.json`, `verification.json`, `benchmark_resultats.csv`, `spark/ecart_public_prive/` et `spark_resultats.json`)

**Résultat principal** : au niveau national, l'IPS moyen des collèges privés sous contrat dépasse celui des collèges publics de 13,13 points en 2016 et de 14,26 points en 2021 (hausse chaque année). Détail par académie dans `ecart_public_prive.parquet`.

**Reproduction** (terminal du service VSCode-python Onyxia) :
1. `git clone https://github.com/CrimiKtr/bigdata_project.git && cd bigdata_project`
2. `export TZ=Europe/Paris && export S3_BUCKET=user-<identifiant>` puis `python src/s3_utils.py check` (doit afficher ACCÈS S3 OK)
3. `pip install -r src/requirements.txt`
4. `bash src/01_ingest.sh` (télécharge le CSV et l'envoie dans raw/)
5. `python src/02_pipeline.py` (nettoyage et agrégation, écrit dans processed/)
6. `python src/03_verify.py` (vérification indépendante en SQL DuckDB)
7. `python src/04_benchmark.py` (mesure pandas contre DuckDB)
8. `python src/05_spark.py` (même nettoyage et même agrégation avec PySpark, lecture S3A, résultat comparé à celui de pandas)

**Reprise après erreur** : chaque script peut être relancé seul, il écrase ses sorties. Si l'accès S3 est refusé, rechargez les clés (voir Prérequis) : elles expirent après environ 12 h. Pour repartir de zéro, supprimez le dossier `bigdata_project/` dans Onyxia → Stockage de données, puis reprenez à l'étape 4. `python src/s3_utils.py ls` liste le contenu du projet sur S3. Le dossier `k8s/` est vide : aucun manifeste Kubernetes n'a été utilisé.
