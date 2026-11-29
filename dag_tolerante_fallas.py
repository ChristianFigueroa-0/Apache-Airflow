from datetime import datetime, timedelta
import random
import logging
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

# Configuración por defecto con estrategias de tolerancia a fallas
default_args = {
    "owner": "estudiante_ctf",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    # Si una tarea falla, Airflow la reintenta hasta 3 veces antes de marcar el DAG como fallido
    "retries": 3,
    "retry_delay": timedelta(seconds=10),
}


def tarea_extraer_datos(**context):
    """Simula la extracción de datos desde una fuente externa propensa a fallos."""
    logging.info("Iniciando extracción de datos desde el servidor remoto...")

    # Simulamos un fallo temporal del 40% para demostrar los reintentos de Airflow
    if random.random() < 0.40:
        raise ConnectionError("Error temporal: Tiempo de espera agotado al conectar con la API.")

    datos_obtenidos = [120, 340, 560, 210, 490]
    logging.info(f"Extracción exitosa. Registros obtenidos: {datos_obtenidos}")
    return datos_obtenidos


def tarea_procesar_datos(**context):
    """Recupera los datos de la tarea anterior mediante XCom y los procesa."""
    ti = context["ti"]
    datos = ti.xcom_pull(task_ids="extraer_datos_api")

    if not datos:
        raise ValueError("No se recibieron datos válidos para procesar.")

    total = sum(datos)
    promedio = total / len(datos)
    logging.info(f"Procesamiento completado -> Total: {total} | Promedio: {promedio:.2f}")


# Definición del DAG (Grafo Acíclico Dirigido)
with DAG(
    dag_id="pipeline_monitoreo_resiliente",
    default_args=default_args,
    description="Ejemplo de flujo tolerante a fallas con reintentos en Apache Airflow",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["tolerancia-a-fallas", "airflow", "etl"],
) as dag:

    # Tarea 1: Verificación del entorno
    verificar_entorno = BashOperator(
        task_id="verificar_disponibilidad",
        bash_command="echo 'Verificando recursos y conectividad del nodo... OK'",
    )

    # Tarea 2: Extracción con tolerancia a fallos
    extraer_datos = PythonOperator(
        task_id="extraer_datos_api",
        python_callable=tarea_extraer_datos,
    )

    # Tarea 3: Transformación y validación
    procesar_datos = PythonOperator(
        task_id="procesar_y_validar",
        python_callable=tarea_procesar_datos,
    )

    # Tarea 4: Notificación de cierre
    notificar_fin = BashOperator(
        task_id="notificar_exito",
        bash_command="echo 'Pipeline finalizado con éxito. Todos los datos fueron respaldados.'",
    )

    # Definición del flujo y dependencias entre tareas
    verificar_entorno >> extraer_datos >> procesar_datos >> notificar_fin
