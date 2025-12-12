#  Mini-Projet Big Data 2 : Clustering des Routines Quotidiennes

##  Vue d'ensemble

Clustering et Analyse du Comportement Quotidien d'un habitant dans une Smart House pendant la periode du Covid-19

**Framework:** PySpark + SparkML  
**Dataset:** Multi-sensor Smart Home Activity (6 mois de données)  
**Durée:** 2 semaines  
**Équipe:** 3 étudiants

---

##  Structure du Projet

```
MINI-PROJET-BIGDATA2/
├── data/                              # Données brutes
│   ├── sensor_sample_float.csv
│   ├── sensor_sample_int.csv
│   └── sensor.csv                    
│
├── outputs/                           # Tous les livrables et visualisations générés
│   ├── cluster_boxplots.png           
│   ├── cluster_distribution_pie.png
│   ├── cluster_heatmap.png
│   ├── cluster_scatter_2d.png
│   ├── cluster_statistics.csv         # Statistiques descriptives par cluster
│   ├── cluster_timeline.png
│   ├── clusters_histogrammes.png
│   ├── clusters_results.csv           # Assignation finale des logements aux clusters
│   ├── daily_activity.png
│   ├── eda_hourly_activity.png
│   ├── elbow_plot.png                 # Courbe elbow pour choix du K optimal
│   └── sensor_coverage_days.png
│
├── Test/                              # Notebooks ou scripts de test / expérimentation
│   └── Comprendre_data.ipynb
│
├── Clustering.ipynb                   # Notebook principal : nettoyage → EDA → clustering → interprétation
├── README.md                          # Description complète du projet, méthodologie et résultats
├── requirements.txt                   # Dépendances Python (pandas, scikit-learn, matplotlib, seaborn, plotly…)
└── streaming.py                       # (Optionnel) Script pour simulation ou ingestion en temps réel


### 3. Téléchargement du dataset

1. Aller sur: https://data.mendeley.com/datasets/t9n68ykfk3/1
2. Télécharger les 3 fichiers CSV
3. Les placer dans le dossier `data/`

---

##  Exécution du Projet


```bash
# Lancer Jupyter
jupyter notebook

# Ouvrir: notebooks/Clustering.ipynb
# Exécuter les cellules dans l'ordre

# Exécuter "python streaming.py" dans le terminal aprés avoir exécuter tous les cellules de notebooks/Clustering.ipynb



## Critères d'Évaluation

### Points Essentiels
-  EDA complète et visualisations
-  Feature Engineering justifié
-  Clustering K-means avec SparkML
-  Choix de K argumenté (Elbow + Silhouette)
-  Interprétation des clusters
-  Visualisations de qualité
-  Rapport structuré

### BONUS 
-  Streaming (Spark Structured Streaming)
-  Features temporelles avancées
-  Algorithmes multiples (K-means + Bisecting K-means)
-  Détection d'anomalies
-  Qualité des visualisations





## 📚 Ressources Utiles

### Documentation
- [PySpark Documentation](https://spark.apache.org/docs/latest/api/python/)
- [SparkML Guide](https://spark.apache.org/docs/latest/ml-guide.html)
- [Article Original](https://doi.org/10.1016/j.dib.2020.106632)

---

## 👥 Auteurs
 
**Membres:**
- Eya NAOUEL
- Nour JEMAIEL
- Zayneb RANNEN

**Professeur:** Aicha Ben Jrad 
**Cours:** Big Data 2  
**Année:** 2025-2026

---

## 📄 Licence

Projet académique - Mini-projet Big Data 


