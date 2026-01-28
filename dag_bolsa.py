from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# 1. Configuración Básica
default_args = {
    'owner': 'francesco',
    'retries': 1,              # Si falla, inténtalo 1 vez más
    'retry_delay': timedelta(minutes=5),
}

# 2. Definición del DAG (El "Jefe" del proceso)
with DAG(
    'pipeline_apple_spark',
    default_args=default_args,
    description='Pipeline que descarga datos de Apple y calcula tendencias con Spark',
    schedule_interval='0 18 * * 1-5',  # Ejecutar a las 18:00, Lun-Vie (Cierre de mercado)
    start_date=datetime(2023, 1, 1),
    catchup=False,
) as dag:

    # Tarea 1: Ejecutar el script de Ingesta
    t1_ingesta = BashOperator(
        task_id='descargar_datos_aapl',
        bash_command='python /ruta/a/tu/proyecto/ingesta.py' # En producción usarías la ruta real
    )

    # Tarea 2: Ejecutar el script de Spark
    t2_procesamiento = BashOperator(
        task_id='calcular_media_movil',
        bash_command='python /ruta/a/tu/proyecto/procesamiento.py'
    )

    # Tarea 3: (Opcional) Notificar fin
    t3_notificacion = BashOperator(
        task_id='notificar_equipo',
        bash_command='echo "¡Proceso de Bolsa terminado con éxito!"'
    )

    # 3. La Orquestación (El Orden de las Flechas)
    # Primero Ingesta -> Luego Procesamiento -> Luego Notificación
    t1_ingesta >> t2_procesamiento >> t3_notificacion