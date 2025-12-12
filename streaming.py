from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.ml.feature import VectorAssembler, StandardScalerModel
from pyspark.ml.clustering import KMeansModel
import time
import random
from datetime import datetime
import pandas as pd

# ============================================================================
# 1. INITIALISATION
# ============================================================================

print(" SPARK STRUCTURED STREAMING - DÉMARRAGE")


import os
os.environ['JAVA_HOME'] = r'C:\Program Files\Eclipse Adoptium\jdk-11.0.29.7-hotspot'

spark = SparkSession.builder \
    .appName("SmartHome_Streaming") \
    .config("spark.sql.streaming.checkpointLocation", "./checkpoint") \
    .config("spark.driver.memory", "2g") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print(" Spark Streaming initialisé")

# ============================================================================
# 2. CHARGER LE MODÈLE ET LE SCALER PRÉ-ENTRAÎNÉS
# ============================================================================
print("\n Chargement du modèle et du scaler...")

try:
    kmeans_model = KMeansModel.load("outputs/kmeans_model")
    scaler_model = StandardScalerModel.load("outputs/scaler_model")
    print(" Modèle K-means chargé")
    print(" Scaler chargé")
    print(f"   Nombre de clusters : {kmeans_model.getK()}")
except Exception as e:
    print(f" ERREUR: {e}")
    print("  Assurez-vous d'avoir exécuté le notebook de clustering d'abord !")
    spark.stop()
    exit(1)

# ============================================================================
# 3. SIMULATEUR DE DONNÉES EN TEMPS RÉEL
# ============================================================================
print("\n Configuration du simulateur...")

# Patterns de comportement (simulés selon l'heure)
def get_simulated_features(hour):
    """
    Simule des features réalistes selon l'heure de la journée
    """
    if 6 <= hour < 9:  # Matin
        return {
            "movement_hours": random.uniform(0.5, 1.5),
            "door_openings": random.randint(1, 3),
            "coffee_uses": random.randint(1, 2),
            "avg_power": random.uniform(15, 25)
        }
    elif 9 <= hour < 12:  # Matinée
        return {
            "movement_hours": random.uniform(1.0, 2.5),
            "door_openings": random.randint(2, 5),
            "coffee_uses": random.randint(0, 1),
            "avg_power": random.uniform(5, 15)
        }
    elif 12 <= hour < 14:  # Midi
        return {
            "movement_hours": random.uniform(0.8, 1.8),
            "door_openings": random.randint(1, 4),
            "coffee_uses": 0,
            "avg_power": random.uniform(10, 20)
        }
    elif 14 <= hour < 18:  # Après-midi
        return {
            "movement_hours": random.uniform(1.5, 3.5),
            "door_openings": random.randint(3, 8),
            "coffee_uses": random.randint(0, 1),
            "avg_power": random.uniform(3, 8)
        }
    elif 18 <= hour < 22:  # Soirée
        return {
            "movement_hours": random.uniform(2.0, 4.0),
            "door_openings": random.randint(1, 4),
            "coffee_uses": 0,
            "avg_power": random.uniform(5, 15)
        }
    else:  # Nuit
        return {
            "movement_hours": random.uniform(0.1, 0.5),
            "door_openings": random.randint(0, 1),
            "coffee_uses": 0,
            "avg_power": random.uniform(2, 5)
        }

# ============================================================================
# 4. FONCTION DE TRAITEMENT DU STREAM
# ============================================================================

cluster_names = {
    0: " Journée Active à la Maison",
    1: " Journée Calme/Repos",
    2: " Journée Très Active (Sorties)",
    3: " Journée Haute Consommation"
}

def process_batch(batch_id):
    """
    Traite un batch de données simulées
    """
    print(f"\n{'='*70}")
    print(f" BATCH #{batch_id} - {datetime.now().strftime('%H:%M:%S')}")
    print(f"{'='*70}")
    
    # Simuler des données basées sur l'heure actuelle
    current_hour = datetime.now().hour
    features_dict = get_simulated_features(current_hour)
    
    print(f"\n Heure actuelle: {current_hour}h")
    print(f" Features simulées:")
    for key, value in features_dict.items():
        if isinstance(value, float):
            print(f"   • {key}: {value:.2f}")
        else:
            print(f"   • {key}: {value}")
    
    # Créer un DataFrame Spark avec les features
    features_df = spark.createDataFrame([features_dict])
    
    # Assembler les features
    feature_cols = ["movement_hours", "door_openings", "coffee_uses", "avg_power"]
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")
    features_assembled = assembler.transform(features_df)
    
    # Normaliser
    features_scaled = scaler_model.transform(features_assembled)
    
    # PRÉDICTION DU CLUSTER
    predictions = kmeans_model.transform(features_scaled)
    
    # Extraire la prédiction
    cluster_id = predictions.select("prediction").collect()[0][0]
    cluster_name = cluster_names.get(cluster_id, f"Cluster {cluster_id}")
    
    print(f"\n PRÉDICTION:")
    print(f"   Cluster: {cluster_id}")
    print(f"   Type: {cluster_name}")
    
    # Détection d'anomalies simples
    anomalies = []
    
    if current_hour >= 22 and features_dict["movement_hours"] > 2:
        anomalies.append("  Activité inhabituelle la nuit")
    
    if current_hour < 10 and features_dict["door_openings"] > 5:
        anomalies.append("  Nombreuses sorties matinales")
    
    if features_dict["avg_power"] > 40:
        anomalies.append("  Consommation électrique élevée")
    
    if anomalies:
        print(f"\n ALERTES:")
        for anomaly in anomalies:
            print(f"   {anomaly}")
    else:
        print(f"\n Comportement normal")
    
    print(f"{'='*70}\n")

# ============================================================================
# 5. BOUCLE DE SIMULATION
# ============================================================================
print("\n DÉMARRAGE DE LA SIMULATION...")
print(" Données générées toutes les 5 secondes")

batch_id = 0
try:
    while True:
        batch_id += 1
        process_batch(batch_id)
        
        # Attendre 5 secondes avant le prochain batch
        time.sleep(5)
        
        # Afficher un résumé toutes les 5 itérations (25 secondes)
        if batch_id % 5 == 0:
            print(f"\n RÉSUMÉ: {batch_id} batches traités")
            print(f"  Durée d'exécution: {batch_id * 5} secondes")
            print("="*80 + "\n")
        
except KeyboardInterrupt:
    print(f"\n\n  ARRÊT DU STREAMING...")
    print(f" {batch_id} batches traités")
    print(f"  Durée totale: {batch_id * 5} secondes")

# ============================================================================
# 6. ALTERNATIVE: STREAMING AVEC RATE SOURCE (AUTOMATIQUE)
# ============================================================================
print("\n" + "="*80)
print(" ALTERNATIVE: Rate Stream Automatique")
print("="*80)

def create_rate_stream():
    """
    Version alternative avec rate stream intégré
    """
    # Créer un stream rate (génération automatique)
    rate_stream = spark.readStream \
        .format("rate") \
        .option("rowsPerSecond", 1) \
        .load()
    
    # Transformer en features simulées
    def simulate_features(batch_df, batch_id):
        if batch_df.count() == 0:
            return
        
        current_hour = datetime.now().hour
        features = get_simulated_features(current_hour)
        
        # Créer DataFrame
        features_df = spark.createDataFrame([features])
        
        # Pipeline ML
        assembler = VectorAssembler(
            inputCols=["movement_hours", "door_openings", "coffee_uses", "avg_power"],
            outputCol="features"
        )
        features_assembled = assembler.transform(features_df)
        features_scaled = scaler_model.transform(features_assembled)
        predictions = kmeans_model.transform(features_scaled)
        
        # Afficher
        cluster_id = predictions.select("prediction").collect()[0][0]
        print(f"Batch {batch_id}: Cluster {cluster_id} - {cluster_names.get(cluster_id)}")
    
    # Démarrer le stream
    query = rate_stream \
        .writeStream \
        .foreachBatch(simulate_features) \
        .trigger(processingTime='5 seconds') \
        .start()
    
    return query

print("\n terminé")