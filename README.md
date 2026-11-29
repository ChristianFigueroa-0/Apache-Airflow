# Apache-Airflow
Use Airflow to author workflows as Directed Acyclic Graphs (DAGs) of tasks. 

# Orquestación de Flujos de Trabajo con Apache Airflow (DAGs y Tolerancia a Fallas)

Este proyecto forma parte de la materia **Computación Tolerante a Fallas** y presenta un reporte práctico sobre **Apache Airflow**, demostrando cómo diseñar, programar y monitorear un flujo de trabajo (*pipeline*) tolerante a fallos mediante un **DAG** (*Directed Acyclic Graph*).

## ¿Qué es Apache Airflow?

**Apache Airflow** es una plataforma de código abierto diseñada para crear, programar y monitorear flujos de trabajo (*workflows*) de manera programática utilizando código Python. 

En lugar de depender de scripts sueltos o tareas `cron` difíciles de mantener, Airflow organiza los procesos como **DAGs (Grafos Acíclicos Dirigidos)**, donde cada nodo representa una tarea independiente y las flechas definen el orden y las dependencias de ejecución.

### Características clave para la Tolerancia a Fallas:
* **Reintentos automáticos (`retries`):** Si una tarea falla por un error temporal (caída de red, API no disponible, bloqueo de base de datos), Airflow puede reintentarla automáticamente tras un tiempo de espera (`retry_delay`).
* **Aislamiento de tareas:** Si un paso del flujo falla, no es necesario reiniciar todo el proceso desde cero; Airflow permite relanzar únicamente la tarea fallida y sus dependientes.
* **Monitoreo y Observabilidad:** Cuenta con una interfaz web (UI) que muestra en tiempo real el estado de cada ejecución (`Success`, `Running`, `Failed`, `Up for retry`) junto con los registros detallados (*logs*).

## Descripción del Ejemplo Implementado (`dag_tolerante_fallas.py`)

Se desarrolló un **DAG** llamado `pipeline_monitoreo_resiliente` que simula un flujo ETL diario compuesto por 4 tareas conectadas secuencialmente:

1. **`verificar_disponibilidad` (`BashOperator`):** Comprueba mediante comandos del sistema que el entorno de trabajo y los directorios temporales estén listos.
2. **`extraer_datos_api` (`PythonOperator`):** Simula la extracción de datos desde un servicio externo con una probabilidad de fallo aleatorio. Está configurado con `retries=3` y un `retry_delay` de 10 segundos para recuperarse automáticamente si ocurre una caída.
3. **`procesar_y_validar` (`PythonOperator`):** Recibe los datos extraídos, calcula métricas de control y valida que la información no esté corrupta antes de guardarla.
4. **`notificar_exito` (`BashOperator`):** Confirma la finalización exitosa de todo el pipeline.

### Estructura de dependencias del DAG:
`verificar_disponibilidad >> extraer_datos_api >> procesar_y_validar >> notificar_exito`

## Cómo utilizar este DAG en Apache Airflow

1. Instala Apache Airflow en tu entorno de Python: `pip install apache-airflow`
2. Copia el archivo `dag_tolerante_fallas.py` dentro de la carpeta `~/airflow/dags/`.
3. Inicia Airflow en modo local desde la terminal: `airflow standalone`
4. Abre el navegador en `http://localhost:8080`, activa el DAG **`pipeline_monitoreo_resiliente`** y observa el grafo de ejecución y los reintentos automáticos en la interfaz web.
