# KafkaMed — guía técnica y guion de video demo

Esta guía explica archivo por archivo cómo funciona KafkaMed y propone un guion para grabar una demo completa: levantar servicios, enviar datos, ver procesamiento en MongoDB, consultar la API y mostrar Power BI.

## 1. Resumen del proyecto

KafkaMed es una plataforma local de monitoreo cardiaco en streaming.

Flujo principal:

```text
CSV -> Producer -> Kafka -> Spark Consumer -> Modelo ML -> MongoDB -> Flask API -> Power BI
```

Qué hace cada parte:

| Parte | Responsabilidad |
|---|---|
| CSV | Contiene registros de pacientes. |
| Producer | Lee el CSV fila por fila y publica cada paciente como JSON en Kafka. |
| Kafka | Recibe y almacena temporalmente los eventos en el topic `heart-records`. |
| Spark Consumer | Lee eventos desde Kafka en streaming, aplica el modelo ML y genera predicciones. |
| Modelo ML | Predice riesgo cardiaco y probabilidad. |
| MongoDB | Guarda las predicciones procesadas. |
| Flask API | Expone los datos de MongoDB por endpoints HTTP. |
| Power BI | Consume la API y visualiza KPIs/gráficos. |

## 2. Estructura del proyecto

```text
TrabajoFinal/
├── artifacts/
│   ├── model.joblib
│   ├── preprocessor.joblib
│   └── metrics.json
├── data/raw/
│   └── heart.csv
├── docker/
│   ├── flask-api/
│   │   ├── Dockerfile
│   │   └── requirements.txt
│   ├── producer/
│   │   ├── Dockerfile
│   │   └── requirements.txt
│   └── spark-consumer/
│       ├── Dockerfile
│       └── requirements.txt
├── docs/
│   └── DEMO_GUIDE.md
├── src/
│   ├── api.py
│   ├── consumer.py
│   ├── producer.py
│   └── train_phase1.py
├── tests/
│   └── test_pipeline_units.py
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## 3. Explicación archivo por archivo

### `Instrucciones.md`

Contiene la idea original del proyecto por fases:

1. Entrenar modelo ML.
2. Crear producer Kafka.
3. Levantar Kafka con Docker.
4. Consumir con Spark Structured Streaming.
5. Guardar predicciones en MongoDB.
6. Exponer API Flask.
7. Visualizar en Power BI.
8. Integrar todo con Docker Compose.
9. Documentar el proyecto.

### `data/raw/heart.csv`

Dataset base de pacientes.

Cada fila representa un paciente con variables como:

- `Age`
- `Sex`
- `ChestPainType`
- `RestingBP`
- `Cholesterol`
- `MaxHR`
- `ExerciseAngina`
- `Oldpeak`
- `ST_Slope`
- `HeartDisease`

### `src/train_phase1.py`

Entrena el modelo de Machine Learning.

Responsabilidades:

1. Cargar el dataset.
2. Separar variables predictoras y variable objetivo `HeartDisease`.
3. Preprocesar columnas numéricas y categóricas.
4. Entrenar Logistic Regression.
5. Calcular métricas.
6. Guardar artefactos en `artifacts/`.

Comando:

```powershell
python src/train_phase1.py --dataset-path data/raw/heart.csv --output-dir artifacts
```

Salida esperada:

```text
[OK] Entrenamiento completado.
[OK] Preprocesador: artifacts/preprocessor.joblib
[OK] Modelo: artifacts/model.joblib
[OK] Métricas: artifacts/metrics.json
```

### `artifacts/preprocessor.joblib`

Preprocesador entrenado.

Convierte los datos crudos al formato que entiende el modelo:

- Imputa valores faltantes.
- Escala variables numéricas.
- Codifica variables categóricas con OneHotEncoder.

### `artifacts/model.joblib`

Modelo entrenado.

Recibe los datos ya transformados y devuelve:

- `prediction`: 0 o 1.
- `probability`: probabilidad de riesgo cardiaco.

### `artifacts/metrics.json`

Métricas del entrenamiento.

Incluye:

- accuracy
- precision
- recall
- f1
- auc_roc
- tamaños de train/test
- timestamp

### `src/producer.py`

Productor Kafka.

Responsabilidades:

1. Leer `heart.csv`.
2. Convertir cada fila a JSON.
3. Enviar cada JSON al topic Kafka `heart-records`.
4. Simular streaming con un intervalo entre mensajes.

Comando local:

```powershell
python src/producer.py --bootstrap-servers localhost:9092 --topic heart-records --max-messages 20 --interval-seconds 0.1
```

Comando Docker recomendado:

```powershell
docker compose run --rm producer --max-messages 20 --interval-seconds 0.1
```

### `src/consumer.py`

Consumidor Spark Structured Streaming.

Responsabilidades:

1. Conectarse a Kafka.
2. Leer mensajes desde `heart-records`.
3. Parsear el JSON de cada paciente.
4. Convertir micro-batches de Spark a pandas.
5. Cargar `preprocessor.joblib` y `model.joblib`.
6. Ejecutar inferencia.
7. Insertar documentos en MongoDB.

Documento guardado en MongoDB:

```json
{
  "patient_data": {...},
  "prediction": 1,
  "probability": 0.82,
  "risk_status": "HIGH",
  "timestamp": "...",
  "source": {
    "topic": "heart-records",
    "epoch_id": 1
  }
}
```

### `src/api.py`

API REST con Flask.

Consulta MongoDB y expone endpoints para Power BI.

Endpoints:

| Endpoint | Uso |
|---|---|
| `/` | Health check. |
| `/patients?limit=N` | Lista pacientes procesados. |
| `/predictions?limit=N` | Lista predicciones. |
| `/stats` | Estadísticas generales. |
| `/risk-summary` | Conteo por riesgo HIGH/LOW. |

Comandos de prueba:

```powershell
curl http://localhost:5000/
curl http://localhost:5000/stats
curl "http://localhost:5000/predictions?limit=5"
curl http://localhost:5000/risk-summary
```

### `docker-compose.yml`

Orquesta todo el sistema.

Servicios:

| Servicio | Rol |
|---|---|
| `kafka` | Broker Kafka en modo KRaft. |
| `kafka-init` | Crea el topic `heart-records`. |
| `mongodb` | Base de datos de predicciones. |
| `spark-consumer` | Job de streaming con PySpark. |
| `flask-api` | API REST para Power BI. |
| `producer` | Herramienta opcional para enviar pacientes. |

Comando principal:

```powershell
docker compose up --build -d
```

Ver estado:

```powershell
docker compose ps
```

Ver logs de Spark:

```powershell
docker compose logs -f spark-consumer
```

Apagar:

```powershell
docker compose down
```

Apagar y borrar volúmenes:

```powershell
docker compose down -v
```

Usar `down -v` solo si querés borrar datos de MongoDB y checkpoints.

### `docker/*/Dockerfile`

Define cómo construir cada imagen Docker:

| Dockerfile | Construye |
|---|---|
| `docker/flask-api/Dockerfile` | Imagen para Flask API. |
| `docker/producer/Dockerfile` | Imagen del producer. |
| `docker/spark-consumer/Dockerfile` | Imagen del consumer Spark con Java y PySpark. |

### `docker/*/requirements.txt`

Dependencias específicas por servicio.

Esto evita instalar paquetes innecesarios en cada contenedor.

### `tests/test_pipeline_units.py`

Tests unitarios básicos.

Verifican:

- Que el producer convierta bien filas pandas a JSON.
- Que el consumer genere documentos válidos para MongoDB.

Comando:

```powershell
python -m unittest discover -s tests -v
```

### `README.md`

Documento principal del proyecto.

Incluye:

- Arquitectura.
- Quick start.
- Comandos principales.
- API.
- Conexión a MongoDB Compass.
- Estructura del proyecto.

## 4. Cómo probar todo de punta a punta

### Paso 1: levantar servicios

```powershell
docker compose up --build -d
```

### Paso 2: verificar contenedores

```powershell
docker compose ps
```

Esperado:

- `kafka`: healthy
- `mongodb`: healthy
- `spark-consumer`: up
- `flask-api`: up

### Paso 3: verificar API vacía o con datos actuales

```powershell
curl http://localhost:5000/stats
```

### Paso 4: enviar registros al pipeline

```powershell
docker compose run --rm producer --max-messages 20 --interval-seconds 0.1
```

### Paso 5: verificar procesamiento en Spark

```powershell
docker compose logs --tail=100 spark-consumer
```

Buscar:

```text
[BATCH X] Inserted N predictions into MongoDB.
```

### Paso 6: verificar MongoDB Compass

URI recomendada si hay conflicto con Mongo local en Windows:

```text
mongodb://root:example@[::1]:27017/admin?authSource=admin&directConnection=true
```

Luego abrir:

```text
kafkamed -> predictions
```

### Paso 7: verificar API con datos nuevos

```powershell
curl http://localhost:5000/stats
curl "http://localhost:5000/predictions?limit=5"
```

### Paso 8: actualizar Power BI

En Power BI:

```text
Actualizar
```

Power BI consume:

```text
http://localhost:5000/predictions?limit=500
```

## 5. Guion sugerido para video demo

### Escena 1 — Presentación del proyecto

Decir:

> Este proyecto se llama KafkaMed. Es una plataforma de monitoreo cardiaco en streaming. Simula la llegada de pacientes desde un CSV, envía esos datos a Kafka, los procesa con Spark Structured Streaming, aplica un modelo de Machine Learning para predecir riesgo cardiaco, guarda los resultados en MongoDB y los visualiza mediante una API Flask conectada a Power BI.

Mostrar:

- `README.md`
- Diagrama de arquitectura

### Escena 2 — Mostrar estructura del proyecto

Comando:

```powershell
dir
```

Decir:

> La carpeta `src` contiene la lógica Python: entrenamiento, producer, consumer y API. La carpeta `docker` contiene los Dockerfiles por servicio. `artifacts` contiene el modelo entrenado y `data/raw` contiene el dataset original.

Mostrar:

```powershell
dir src
dir docker
dir artifacts
dir data\raw
```

### Escena 3 — Mostrar el modelo entrenado

Comando:

```powershell
type artifacts\metrics.json
```

Decir:

> El modelo ya está entrenado. Acá vemos las métricas principales: accuracy, precision, recall, F1 y AUC-ROC. El modelo y el preprocesador se guardan con joblib para ser usados luego por Spark.

Opcional, si querés reentrenar en vivo:

```powershell
python src/train_phase1.py --dataset-path data/raw/heart.csv --output-dir artifacts
```

### Escena 4 — Levantar toda la arquitectura

Comando:

```powershell
docker compose up --build -d
```

Decir:

> Este comando construye y levanta los servicios principales: Kafka, MongoDB, Spark Consumer y Flask API. Uso `-d` porque estos servicios quedan corriendo en segundo plano.

### Escena 5 — Verificar servicios

Comando:

```powershell
docker compose ps
```

Decir:

> Verifico que Kafka y MongoDB estén healthy, y que Spark Consumer y Flask API estén corriendo.

### Escena 6 — Verificar API antes de enviar datos

Comandos:

```powershell
curl http://localhost:5000/
curl http://localhost:5000/stats
```

Decir:

> La API Flask responde correctamente. El endpoint `/stats` muestra cuántos pacientes han sido procesados y el resumen de riesgos.

### Escena 7 — Enviar pacientes al topic Kafka

Comando:

```powershell
docker compose run --rm producer --max-messages 20 --interval-seconds 0.1
```

Decir:

> Ahora ejecuto el producer. Este servicio lee 20 filas del CSV y las envía como mensajes JSON al topic `heart-records` en Kafka.

Mostrar salida esperada:

```text
[SENT] 1/20 -> topic=heart-records...
[SENT] 2/20 -> topic=heart-records...
```

### Escena 8 — Mostrar procesamiento con Spark

Comando:

```powershell
docker compose logs --tail=100 spark-consumer
```

Decir:

> Spark Structured Streaming está escuchando Kafka. Cuando llegan mensajes, los procesa en micro-batches, aplica el modelo de Machine Learning y guarda las predicciones en MongoDB.

Buscar en pantalla:

```text
[BATCH X] Inserted 20 predictions into MongoDB.
```

### Escena 9 — Mostrar MongoDB Compass

Conectar Compass con:

```text
mongodb://root:example@[::1]:27017/admin?authSource=admin&directConnection=true
```

Decir:

> En MongoDB Compass puedo ver la base `kafkamed` y la colección `predictions`. Cada documento contiene los datos originales del paciente, la predicción, la probabilidad y el estado de riesgo.

Mostrar campos:

- `patient_data`
- `prediction`
- `probability`
- `risk_status`
- `timestamp`

### Escena 10 — Mostrar API con predicciones

Comandos:

```powershell
curl http://localhost:5000/stats
curl "http://localhost:5000/predictions?limit=5"
```

Decir:

> La API consulta MongoDB y devuelve los datos en JSON. Esta capa desacopla Power BI de la base de datos y permite consumir los resultados como un servicio HTTP.

### Escena 11 — Mostrar Power BI

Mostrar dashboard.

Decir:

> Power BI consume el endpoint `/predictions`. En el dashboard se muestran KPIs como total de pacientes, cantidad de pacientes HIGH y LOW, porcentaje de alto riesgo y probabilidad promedio. También se visualizan relaciones entre edad, colesterol, tipo de dolor de pecho y riesgo.

Botón:

```text
Actualizar
```

Decir:

> Al actualizar Power BI, se vuelven a consumir los datos desde la API Flask.

### Escena 12 — Cierre

Decir:

> En resumen, KafkaMed demuestra un pipeline Big Data básico pero completo: ingesta en streaming con Kafka, procesamiento con Spark, inferencia con Machine Learning, persistencia en MongoDB, exposición mediante API REST y visualización en Power BI.

## 6. Comandos rápidos de referencia

```powershell
# Levantar stack
docker compose up --build -d

# Ver estado
docker compose ps

# Ver logs de Spark
docker compose logs -f spark-consumer

# Enviar pacientes
docker compose run --rm producer --max-messages 20 --interval-seconds 0.1

# Probar API
curl http://localhost:5000/
curl http://localhost:5000/stats
curl "http://localhost:5000/predictions?limit=5"
curl http://localhost:5000/risk-summary

# Ejecutar tests
python -m unittest discover -s tests -v

# Apagar servicios
docker compose down
```

## 7. Errores comunes

### `docker compose up --build` parece no terminar

Es normal si no usás `-d`. Los servicios quedan corriendo y Docker muestra logs.

Usar:

```powershell
docker compose up --build -d
```

### Compass muestra `Authentication failed`

En esta máquina hay un Mongo local escuchando en `127.0.0.1:27017`. Usar:

```text
mongodb://root:example@[::1]:27017/admin?authSource=admin&directConnection=true
```

### Power BI no muestra nuevos datos

1. Enviar nuevos mensajes con el producer.
2. Esperar unos segundos.
3. Click en `Actualizar` en Power BI.

### No aparecen documentos en MongoDB

Revisar logs de Spark:

```powershell
docker compose logs --tail=100 spark-consumer
```

Buscar:

```text
Inserted N predictions into MongoDB.
```
