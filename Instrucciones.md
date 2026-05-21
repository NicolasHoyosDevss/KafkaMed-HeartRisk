Quiero desarrollar un proyecto llamado KafkaMed, una plataforma de monitoreo cardiaco en streaming con Apache Kafka.

El objetivo final es construir un sistema completo que tome registros médicos de pacientes desde un CSV, los envíe en tiempo real a Kafka, los procese con Spark Structured Streaming, aplique un modelo de Machine Learning para predecir riesgo cardiaco, guarde los resultados en MongoDB, los exponga mediante una API Flask y finalmente los visualice en Power BI.

El proyecto debe desarrollarse por fases, no todo de una vez.

## Fase 1: Modelo de Machine Learning
Primero quiero entrenar un modelo con el dataset Heart Failure Prediction de Kaggle.
El modelo debe predecir si un paciente tiene riesgo o no.
Necesito:
- cargar el dataset
- limpiar/preprocesar datos
- entrenar un modelo sencillo, por ejemplo Logistic Regression o Random Forest
- calcular métricas: accuracy, precision, recall, F1 y AUC-ROC
- guardar el modelo entrenado con joblib o pickle

## Fase 2: Productor Kafka
Crear un producer.py que lea el CSV fila por fila.
Cada fila representa un paciente nuevo.
El productor debe convertir cada fila a JSON y enviarla al topic de Kafka llamado `heart-records`.
Debe enviar los registros con un pequeño intervalo de tiempo para simular streaming en tiempo real.

## Fase 3: Kafka con Docker
Configurar Apache Kafka en Docker Compose.
Kafka debe estar disponible en el puerto 9092.
También puede usarse Zookeeper o modo KRaft.
El objetivo es que el productor pueda conectarse al broker y publicar mensajes en el topic.

## Fase 4: Consumidor con Spark Structured Streaming
Crear un consumidor usando PySpark Structured Streaming.
Este consumidor debe:
- conectarse al topic `heart-records`
- leer los mensajes JSON desde Kafka
- transformar los datos al formato esperado por el modelo
- aplicar el modelo de Machine Learning
- generar una predicción de riesgo
- añadir timestamp de procesamiento
- guardar el resultado en MongoDB

## Fase 5: MongoDB
Configurar MongoDB en Docker.
Debe guardar las predicciones con campos como:
- datos del paciente
- predicción
- probabilidad
- timestamp
- estado de riesgo

## Fase 6: API Flask
Crear una API REST con Flask que consulte MongoDB.
Debe tener estos endpoints:
- `/patients`: listar pacientes procesados
- `/predictions`: listar predicciones
- `/stats`: mostrar estadísticas generales
- `/risk-summary`: resumen de pacientes en riesgo y sin riesgo

La API será consumida luego desde Power BI.

## Fase 7: Power BI
Crear un dashboard conectado a la API Flask.
Debe tener mínimo cuatro visualizaciones:
- distribución de riesgo
- evolución temporal de alertas
- mapa o gráfico de variables correlacionadas
- tabla de pacientes de alto riesgo activos

## Fase 8: Docker Compose final
Crear un `docker-compose.yml` que levante:
- Kafka
- Zookeeper o KRaft
- MongoDB
- Spark
- Flask API

El sistema final debe poder ejecutarse con:

```bash
docker compose up

## Fase 9: README e informe técnico

Crear documentación clara del proyecto:

arquitectura general
flujo de datos
explicación de Kafka frente a socket simple
métricas del modelo
instrucciones de instalación y ejecución
capturas o evidencia de funcionamiento

Quiero que me ayudes a construir este proyecto paso a paso, empezando por la Fase 1. No avances a otra fase hasta que la fase actual esté funcionando.