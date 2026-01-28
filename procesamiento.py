import os
import sys

# --- CONFIGURACIÓN DE JAVA (La ruta que ya funcionaba en tu Mac) ---
# Asegúrate de que esta sea TU ruta correcta de Java 17
os.environ["JAVA_HOME"] = "/opt/homebrew/Cellar/openjdk@17/17.0.17/libexec/openjdk.jdk/Contents/Home"
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.window import Window
import pyspark.sql.functions as F

def procesar_datos(ticker):
    # 1. CAMBIO DE NOMBRES
    nombre_entrada = f"{ticker}_raw.parquet"
    nombre_salida = f"{ticker}_resultado.parquet"

    if not os.path.exists(nombre_entrada):
        print(f"⚠️ No existe el archivo {nombre_entrada}. Ejecuta la ingesta primero.")
        return False

    print(f"⚙️ Iniciando Spark para procesar: {ticker}...")

    spark = SparkSession.builder \
        .appName(f"Analisis_{ticker}") \
        .getOrCreate()

    try:
        # 2. CAMBIO DE LECTURA: Usamos .parquet()
        df = spark.read.parquet(nombre_entrada)

        # Lógica de Ventana y Cálculos
        ventana_20_dias = Window.orderBy("Date").rowsBetween(-19, 0)
        df_transformado = df.withColumn("Promedio_20dias", F.avg("Close").over(ventana_20_dias)) \
            .withColumn("Tendencia", 
                        F.when(F.col("Close") > F.col("Promedio_20dias"), "🐂 ALCISTA (BULL)")
                        .otherwise("🐻 BAJISTA (BEAR)"))
        
        resultado_final = df_transformado.select("Date", "Close", "Promedio_20dias", "Tendencia")

        # 3. CAMBIO DE ESCRITURA: Guardamos el resultado final también en Parquet
        print("💾 Guardando resultados...")
        resultado_pandas = resultado_final.toPandas()
        resultado_pandas.to_parquet(nombre_salida, index=False)
        
        print(f"✅ Procesamiento terminado. Guardado en: {nombre_salida}")
        return True
        
    except Exception as e:
        print(f"❌ Error en Spark: {e}")
        return False
    finally:
        spark.stop()

if __name__ == "__main__":
    procesar_datos("TSLA")