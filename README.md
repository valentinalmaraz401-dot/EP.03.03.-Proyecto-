# Proyecto 4: Análisis Distribuido de Logs de un Servidor Web con Apache Spark

[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Python](https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![PySpark](https://img.shields.io/badge/PySpark-RDD%20%7C%20DataFrames%20%7C%20Streaming-orange)](https://spark.apache.org/docs/latest/api/python/)
[![Estado](https://img.shields.io/badge/Estado-Completado-brightgreen)]()

---

## Información General del Equipo

* **Asignatura:** Manejo Masivo de Datos
* **Proyecto:** EP.03.03 — Proyecto 4: Logs de un Servidor Web
* **Repositorio Oficial:** [https://github.com/valentinalmaraz401-dot/EP.03.03.-Proyecto-](https://github.com/valentinalmaraz401-dot/EP.03.03.-Proyecto-)
* **Integrantes y Roles:**
  * **Valentín Almaraz Martínez:** Configuración de entorno distribuido en Linux, ingesta y parseo masivo de registros mediante RDD y expresiones regulares (`01`), análisis de distribución temporal de tráfico, implementación del flujo de ingesta continua con Structured Streaming (`03`), documentación técnica y reporte ejecutivo.
  * **Saúl:** Análisis analítico con DataFrames y Spark SQL, detección de errores HTTP (`4xx`/`5xx`), identificación de direcciones IP sospechosas mediante Window Functions (`02`), unificación de pipeline y demostración en vivo.

---

## 1. Planteamiento del Problema y Objetivo

Los servidores web de alto tráfico generan millones de registros diarios (*access logs*) que documentan cada petición recibida: dirección IP de origen, marca de tiempo (*timestamp*), método HTTP, ruta solicitada, protocolo, código de estado y bytes transferidos. Analizar estos volúmenes de datos mediante herramientas tradicionales de un solo hilo resulta ineficiente y propenso a cuellos de botella de memoria.

### Objetivo Principal
Diseñar e implementar un **pipeline de procesamiento distribuido de extremo a extremo utilizando Apache Spark 3.5.3 (PySpark)** capaz de ingerir, limpiar, estructurar y analizar un archivo real de logs de servidor web de aproximadamente **4.47 millones de registros** (`access_log.gz`), abarcando tanto procesamiento por lotes (*Batch Processing* con RDDs y DataFrames) como procesamiento continuo en tiempo casi real (*Structured Streaming*).

---

## 2. Arquitectura y Flujo de Datos del Pipeline

El flujo técnico del proyecto se divide en cuatro etapas secuenciales e interdependientes:

```text
[DATOS/access_log.gz (~4.47M líneas)]
               │
               ▼
┌──────────────────────────────────────────────────────────┐
│ ETAPA 1: Ingesta Distribuida y Parseo (RDD + Regex)      │
│ • Lectura con sparkContext.textFile()                    │
│ • Extracción de 7 campos con patrón Apache Combined Log  │
│ • Filtrado de líneas corruptas/malformadas               │
│ • Conversión a DataFrame tipado y persistencia (.cache)  │
└──────────────────────────────────────────────────────────┘
               │
        ┌──────┴──────┐
        ▼             ▼
┌───────────────────┐ ┌────────────────────────────────────┐
│ ETAPA 2:          │ │ ETAPA 3:                           │
│ Análisis de       │ │ Distribución Temporal y            │
│ Errores e IPs     │ │ Structured Streaming (Bonus)       │
│ • Top 10 errores  │ │ • Tráfico por hora (00h a 23h)     │
│   HTTP (4xx/5xx)  │ │ • Detección de horas pico (8:00 AM)│
│ • Window Function │ │ • readStream con micro-lotes (10s) │
│   (dense_rank)    │ │ • Checkpoint y archivado automático│
└───────────────────┘ └────────────────────────────────────┘
```

---

## 3. Estructura del Repositorio

```text
EP.03.03.-Proyecto-/
├── 01_ingesta_parseo.ipynb          # Módulo 1: Lectura RDD, Regex y conversión a DataFrame
├── 02_analisis_errores_ips.ipynb    # Módulo 2: Top 10 errores HTTP y Window Functions por IP
├── 03_trafico_streaming.ipynb       # Módulo 3: Tráfico por hora y Bonus Structured Streaming
├── Proyecto4_Logs_Completo.ipynb    # Pipeline unificado ejecutable de extremo a fin
├── capturas/                        # Evidencias gráficas de ejecución de cada etapa
│   ├── 01_descarga_dataset.png
│   ├── 02_parseo_rdd_df.png
│   ├── 02_parseo_rdd_df_2.png
│   ├── 03_top10_errores.png
│   ├── 04_ips_sospechosas_window.png
│   ├── 05_trafico_por_hora.png
│   ├── 05_trafico_por_hora_2.png
│   ├── 06_bonus_streaming.png
│   ├── 06_bonus_streaming_2.png
│   └── 06_bonus_streaming_3.png
├── .gitignore                       # Exclusión de datasets pesados, checkpoints y entornos
└── README.md                        # Documentación técnica del repositorio
```

*(Nota: Por buenas prácticas de control de versiones, los directorios `DATOS/`, `ENTRADA/`, `ARCHIVO/` y `chk-point-dir/` están excluidos en `.gitignore` y se generan dinámicamente durante la ejecución).*

---

## 4. Explicación Detallada por Módulo

### Módulo 1: Ingesta Distribuida y Parseo (`01_ingesta_parseo.ipynb`)
* **Tecnologías:** `SparkSession`, `SparkContext` (RDD API), módulo `re` de Python, `StructType` / `StructField`.
* **¿Qué se hace?**
  1. Se inicializa `SparkSession` en modo local multi-hilo con asignación controlada de memoria para el *driver*.
  2. Se lee el archivo comprimido `DATOS/access_log.gz` directamente como un RDD de texto distribuido (`sc.textFile()`), aprovechando la descompresión nativa de Hadoop/Spark sin necesidad de extraer manualmente el archivo en disco.
  3. Se aplica una expresión regular compilada sobre cada partición del RDD (`mapPartitions`) para descomponer cada línea cruda en 7 atributos estructurados: `ip`, `timestamp`, `metodo`, `endpoint`, `protocolo`, `status` (entero) y `bytes` (entero largo, convirtiendo `-` a `0`).
  4. Se descartan los registros que no cumplen con el formato estándar para garantizar integridad de datos y se transforma el RDD limpio en un **DataFrame de Spark** almacenado en memoria (`cache()`).

### Módulo 2: Análisis de Errores HTTP e IPs Sospechosas (`02_analisis_errores_ips.ipynb`)
* **Tecnologías:** Spark SQL Functions (`col`, `count`, `desc`, `dense_rank`), `Window`.
* **¿Qué se hace?**
  1. **Top 10 Códigos de Error HTTP:** Se filtran todas las peticiones con códigos de estado mayores o iguales a `400` (`status >= 400`, abarcando errores de cliente `4xx` como `404 Not Found` o `403 Forbidden`, y errores de servidor `5xx`), se agrupan por código y endpoint, y se ordenan descendentemente para detectar los recursos con mayor tasa de fallo.
  2. **Detección de IPs Sospechosas mediante Window Functions:** Se agrupa el tráfico por dirección `ip` y `status` de error, y se aplica una función de ventana (`Window.partitionBy("status").orderBy(col("total_peticiones").desc())`) combinada con `dense_rank()` para jerarquizar y aislar las direcciones IP con comportamiento anómalo (posibles escaneos de vulnerabilidades, *scraping* agresivo o ataques de denegación de servicio).

### Módulo 3: Distribución Temporal y Structured Streaming (`03_trafico_streaming.ipynb`)
* **Tecnologías:** `to_timestamp`, `hour`, `readStream`, `writeStream`, `regexp_extract`, `trigger(processingTime="10 seconds")`.
* **¿Qué se hace?**
  1. **Análisis de Tráfico por Hora:** Se convierte la cadena de fecha del log (`dd/MMM/yyyy:HH:mm:ss Z`) a un tipo `TimestampType` real de Spark, se extrae la hora del día (`0` a `23`) y se contabiliza el volumen de peticiones por franja horaria, identificando las horas pico de demanda del servidor (con máximo registrado a las **08:00 AM**).
  2. **Simulación de Ingesta Continua (Bonus Structured Streaming):**
     * Se particiona una muestra del dataset en 3 archivos independientes (`lote_1.log`, `lote_2.log`, `lote_3.log`) depositados en `./ENTRADA/`.
     * Se configura un flujo continuo con `spark.readStream` leyendo un archivo por micro-lote (`maxFilesPerTrigger=1`), parseando con `regexp_extract` nativo de Spark SQL y actualizando en tiempo real el conteo acumulado de códigos HTTP (`outputMode("complete")`) cada **10 segundos**.
     * Se habilita tolerancia a fallos mediante `checkpointLocation` (`./chk-point-dir`) y limpieza automática moviendo cada archivo ya procesado hacia `./ARCHIVO/` (`cleanSource="archive"`).

---

## 5. Resultados y Hallazgos Clave

1. **Volumen Procesado:** Se procesaron exitosamente más de **4.47 millones de registros** web sin desbordamiento de memoria gracias a la evaluación perezosa (*lazy evaluation*) y el particionamiento distribuido de Spark.
2. **Comportamiento del Tráfico HTTP:** La mayoría de las respuestas corresponden a tráfico exitoso (`200 OK` y `304 Not Modified`), mientras que los errores `404 Not Found` concentran la mayor parte de incidencias `4xx` sobre rutas específicas.
3. **Patrón Horario:** La actividad del servidor presenta una curva ascendente marcada en las primeras horas de la mañana, alcanzando su **hora pico a las 08:00 AM**, información crítica para dimensionar ventanas de mantenimiento y autoescalado de infraestructura.
4. **Eficiencia en Streaming:** El motor de Structured Streaming procesó secuencialmente los 3 micro-lotes (`Batch 0`, `Batch 1` y `Batch 2`) con un intervalo de disparo de `10 seconds`, archivando automáticamente cada lote tras su consolidación en estado.

---

## 6. Evidencias de Ejecución

### Etapa 1: Descarga del Dataset e Ingesta / Parseo (RDD $\rightarrow$ DataFrame)
![Descarga del dataset](capturas/01_descarga_dataset.png)
![Parseo RDD a DataFrame](capturas/02_parseo_rdd_df.png)

### Etapa 2: Top 10 Errores HTTP e IPs Sospechosas (Window Functions)
![Top 10 errores HTTP](capturas/03_top10_errores.png)
![IPs sospechosas con Window](capturas/04_ips_sospechosas_window.png)

### Etapa 3: Distribución de Tráfico por Hora y Structured Streaming (Bonus)
![Tráfico por hora](capturas/05_trafico_por_hora.png)
![Structured Streaming](capturas/06_bonus_streaming.png)

---

## 7. Guía Rápida de Reproducción Local

### Requisitos Previos
* Sistema Operativo Linux / macOS o WSL2 en Windows.
* **Java JDK 11 o 17** instalado y configurado (`JAVA_HOME`).
* **Python 3.10+** y entorno virtual (`venv`).
* **Apache Spark 3.5.3 / PySpark**.

### Pasos de Ejecución
1. **Clonar el repositorio:**
   ```bash
   git clone https://github.com/valentinalmaraz401-dot/EP.03.03.-Proyecto-.git
   cd EP.03.03.-Proyecto-
   ```
2. **Crear y activar el entorno virtual e instalar dependencias:**
   ```bash
   python3 -m venv venv
   source venv/bin/activate
   pip install pyspark==3.5.3 jupyterlab pandas matplotlib
   ```
3. **Descargar el dataset en la carpeta `DATOS/`:**
   ```bash
   mkdir -p DATOS
   wget -O DATOS/access_log.gz <URL_DEL_DATASET_ACCESS_LOG>
   ```
4. **Iniciar JupyterLab y ejecutar los notebooks:**
   ```bash
   jupyter lab
   ```
   Ejecutar secuencialmente `01_ingesta_parseo.ipynb` $\rightarrow$ `02_analisis_errores_ips.ipynb` $\rightarrow$ `03_trafico_streaming.ipynb`, o directamente el flujo completo en `Proyecto4_Logs_Completo.ipynb`.