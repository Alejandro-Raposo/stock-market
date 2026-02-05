Stock Market ETL Pipeline con Airflow & Astro SDK
Este proyecto implementa una arquitectura robusta de Data Orchestration para la ingesta, procesamiento y carga de datos bursátiles en tiempo real (NVIDIA - NVDA) utilizando Apache Airflow y contenedores Docker.

🛠️ Stack Tecnológico
Orquestación: Apache Airflow (Astro CLI).

Contenerización: Docker & Docker Compose.

Procesamiento de Datos: Apache Spark (PySpark) ejecutado en contenedores Docker dedicados.

Almacenamiento (Data Lake): MinIO (S3-compliant storage).

Data Warehouse: PostgreSQL.

Notificaciones: Slack API Integrations.

🔄 Flujo del Pipeline (ETL)
Sensor: Monitoreo activo de la API de Yahoo Finance para verificar disponibilidad.

Extract: Obtención de datos históricos de precios en formato JSON.

Load (Stage 1): Carga de datos brutos en un bucket de MinIO.

Transform: Ejecución de un job de Spark mediante DockerOperator para limpiar y formatear los datos a CSV.

Load (Stage 2): Ingesta automatizada del CSV procesado en PostgreSQL mediante S3ToSqlOperator.

Alerting: Sistema de notificaciones en Slack para monitorizar el éxito o fallo de las ejecuciones.