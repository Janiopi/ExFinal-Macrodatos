# Plan del laboratorio final CC531-A · SIEN-HIS en Spark y HDFS

El proyecto analiza el estado nutricional de menores de cinco años atendidos en establecimientos de salud, Perú, primer semestre de 2026.

El trabajo consiste en reutilizar el clúster Ubuntu de VirtualBox y la VM de la PC4, automatizar la ingesta desde la PNDA, construir una base lógica con Spark SQL y Hive Metastore, ejecutar cuatro consultas con ML en ambos entornos y demostrar las dos ejecuciones en vivo. Este documento planifica la parte práctica de **14 puntos**. La parte teórica vale **6 puntos** y se resuelve individualmente, en el laboratorio, con hoja y lapicero.

## 1. Fijar el recurso y las preguntas

- **Fuente.** El INS/CENAN publica los datos en la Plataforma Nacional de Datos Abiertos. Usar *BD SIEN-HIS Niños menores de 5 años Primer semestre 2026*. La ficha del recurso registra **27 de agosto de 2026**, **91.59 MB** y **61 entradas** en el ZIP, incluidos directorios. La PNDA lista CSV de `Pt/` y `Hb/`. Usar `Pt/` para las cuatro consultas y conservar el ZIP original como dataset de entrega. El equipo ya comprobó la exclusividad del SIEN. [Ficha del recurso](https://www.datosabiertos.gob.pe/node/27560) · [Dataset en PNDA](https://www.datosabiertos.gob.pe/dataset/sien-sistema-de-informaci%C3%B3n-del-estado-nutricional-de-ni%C3%B1os-y-gestantes-per%C3%BA-inscenan)
- **Antecedentes para el informe y la presentación.** El boletín del INS sobre SIEN-HIS 2024 analiza peso, talla y estado nutricional de menores de cinco años. El informe gerencial 2025 es un antecedente institucional del mismo sistema. Identificar cada antecedente por su período. La extracción del proyecto corresponde a 2026-I. Interpretar las observaciones como registros de la población atendida. [Boletín del INS sobre 2024](https://boletin.ins.gob.pe/numeros/2025/31-1/vigilancia-nutricional-sistema-informacion-estado-nutricional-ninos/) · [Informe gerencial 2025](https://www.gob.pe/institucion/ins/informes-publicaciones/8074913-informe-gerencial-sien-his-ninos-2025)
- **Primera validación de datos.** Ejecutar una ingesta piloto de un CSV, revisar el diccionario oficial de 2026 y documentar el significado de una fila, encabezados exactos, delimitador, codificación, separador decimal, unidades, códigos de nulos, categorías, campos de fecha y geografía, y disponibilidad de un identificador anonimizado. Los nombres de columnas siguientes son alias previstos del ELT. [Diccionario oficial](https://www.datosabiertos.gob.pe/dataset/sien-sistema-de-informaci%C3%B3n-del-estado-nutricional-de-ni%C3%B1os-y-gestantes-per%C3%BA-inscenan-40)

| Ítem para el informe y las diapositivas | Pregunta | Objetivo y entradas candidatas | Respuesta de la consulta |
|---|---|---|---|
| Q1 · Regresión MLP | ¿Qué peso en kg estima un perceptrón multicapa a partir de la edad, la talla y el sexo? | Etiqueta `peso_kg`. Entradas `talla_cm`, `edad_meses` y sexo codificado | Peso observado, estimado y error. Resumen del error por tramo de edad |
| Q2 · Regresión SVR | ¿Qué peso estima una regresión de vectores de soporte con esos mismos datos? | Mismas entradas, etiqueta y particiones que Q1 | Mismo resumen de error para comparar los dos regresores |
| Q3 · Clasificación Random Forest | ¿Qué registros clasifica el bosque como desnutrición crónica con la edad, el peso y el sexo? | Etiqueta oficial de desnutrición crónica o derivación documentada de talla para la edad si el diccionario lo permite. Entradas `edad_meses`, `peso_kg` y sexo codificado | Etiqueta observada, clase predicha y matriz de confusión |
| Q4 · Clasificación KNN | ¿Qué registros clasifica KNN como desnutrición crónica a partir de sus vecinos en esas variables? | Mismas entradas, etiqueta y particiones que Q3 | Misma matriz y métricas para comparar los dos clasificadores |

Mantener peso y talla como columnas decimales en Spark SQL y convertirlas a `Double` para los vectores. Para Q1 y Q2, excluir IMC, puntajes y categorías derivados del peso. Para Q3 y Q4, excluir talla, puntaje Z de talla para la edad y cualquier campo que reproduzca la etiqueta. Si el piloto no permite construir la etiqueta con respaldo del diccionario, fijar otra categoría nutricional documentada antes de implementar los modelos y eliminar sus variables definitorias de las entradas.

## 2. Reutilizar las VMs y verificar el clúster

| Entorno | Servicios y recursos | Prueba de que está listo |
|---|---|---|
| `master` | Ubuntu, 2 vCPU, 2 GiB, VDI de 15 GB. NameNode, Spark Master Standalone, driver en modo `client` y Hive Metastore | NameNode activo, dos DataNodes vivos, dos Spark Workers registrados y catálogo accesible |
| `worker1` y `worker2` | Ubuntu, mismas especificaciones. Cada uno con DataNode y Spark Worker. Un executor de un núcleo por worker como arranque | La pestaña *Executors* de la aplicación muestra ejecución en ambos hosts |
| VM de la PC4 | Registrar sus recursos reales. Spark `local[2]` si dispone de dos vCPU, catálogo Hive propio y, si ya cuenta con HDFS local o se puede habilitar, NameNode/DataNode en la misma VM | Una consulta de Spark SQL funciona tras abrir una segunda sesión y la app se ejecuta íntegramente en esa VM |

El diagrama de la rúbrica es ilustrativo. El texto exige **un maestro y dos o más workers**, así que la topología existente cumple el mínimo de VMs. La guía adjunta ya contiene comandos Bash ejecutados dentro de Ubuntu. Del lado de Pop!_OS, VirtualBox administra las VMs, la red host-only `vboxnet0` permite el acceso al clúster y NAT da salida a Internet para la ingesta. Resolver `master`, `worker1` y `worker2` hacia sus IP host-only reales. Los puertos 8080 y 4040 de abajo son los predeterminados de Spark. [Spark Standalone 3.5.8](https://spark.apache.org/docs/3.5.8/spark-standalone.html)

1. **Inventariar antes de instalar.** En Pop!_OS y cada VM revisar `df -h`. En cada VM revisar también `free -h`, `ip -br addr` y `java -version`. La captura del anfitrión muestra 89 % de uso en `/`. Confirmar dónde están los VDI y cuánto espacio tienen para el ZIP, los Parquet y el *spill*. Usar `lvextend` únicamente si `lsblk` y `sudo vgs` confirman un volumen LVM con espacio libre. Registrar las versiones reales. La guía propone Hadoop 3.3.6, Spark 3.5.8 binario para Hadoop 3 y Java 11 para Spark. [Compatibilidad de Spark 3.5.8](https://spark.apache.org/docs/3.5.8/)
2. **Levantar el HDFS existente.** Desde el master verificar resolución y SSH hacia los workers para los scripts, `hdfs getconf -confKey fs.defaultFS` y `hdfs dfsadmin -report`. Si HDFS está apagado, iniciar con los scripts de la instalación existente. Crear un directorio de trabajo y otro de event logs con el usuario que ejecutará Spark. Probar escritura y lectura. Usar replicación 2 en los archivos del clúster si ambos DataNodes están operativos y 1 en el HDFS de la VM de la PC4. Conservar la configuración y los datos existentes del NameNode.
3. **Configurar Standalone sobre HDFS.** Reutilizar la instalación de Spark de la guía, `JAVA_HOME`, `HADOOP_CONF_DIR`, la carpeta temporal por nodo y el event logging. Poner los dos hostnames en `$SPARK_HOME/conf/workers` y fijar `SPARK_MASTER_HOST=master`. Iniciar `start-master.sh` y `start-workers.sh` desde el master o arrancar cada worker explícitamente. Para esta práctica usar `spark://master:7077` y prescindir de `spark.master yarn`, `spark.yarn.jars` y `start-yarn.sh`. Pasar `--master` en cada ejecución y usar un perfil de configuración por entorno. Mantener los permisos HDFS acotados al usuario del laboratorio.
4. **Hacer un smoke test que demuestre cómputo.** Desde el master abrir Spark, leer los archivos de prueba de HDFS, repartir la carga en varias particiones y ejecutar una acción. Verificar el master web UI en `http://master:8080` y los ejecutores y tareas por host en `http://master:4040`, usando la IP host-only desde Pop!_OS si allí no resuelve `master`. Guardar logs de eventos en HDFS para recuperar las vistas después de finalizar la app.

Configuración inicial para probar en VMs de 2 GiB. Revisar consumo real con los servicios levantados antes de la corrida completa.

~~~bash
# En el master, con Spark, HDFS y los dos workers iniciados
spark-shell --master spark://master:7077 --deploy-mode client \
  --driver-memory 512m --executor-memory 512m \
  --executor-cores 1 --total-executor-cores 2 \
  --conf spark.sql.shuffle.partitions=8
~~~

Empezar con `SPARK_DAEMON_MEMORY=256m` como heap del daemon de Spark en las tres VMs y comprobar su estabilidad. En los workers, empezar con `SPARK_WORKER_CORES=1` y `SPARK_WORKER_MEMORY=768m`. Revisar en particular la suma de los heaps de NameNode, Metastore y driver en el master. Definir `SPARK_LOCAL_DIRS` como una ruta absoluta y escribible. Medir también el consumo del sistema operativo, DataNode y la memoria del executor fuera del heap. Para la VM de la PC4 usar `spark-shell --master 'local[2]' --driver-memory 512m --conf spark.sql.shuffle.partitions=8` si su configuración lo permite. Encender los dos entornos por separado al medir. [Configuración Standalone](https://spark.apache.org/docs/3.5.8/spark-standalone.html#cluster-launch-scripts) · [Monitorización de Spark](https://spark.apache.org/docs/3.5.8/monitoring.html)

## 3. Configurar Hive Metastore y probar persistencia

**Ruta principal.** Levantar un servicio Hive Metastore en el master, accesible por Thrift. Spark 3.5.8 utiliza por defecto el cliente Hive 2.3.9. Usar un servicio compatible, preferentemente de la misma versión, y validar al inicio la versión de Java de cada proceso. Para el laboratorio, un único proceso Metastore puede usar Derby persistente mediante una ruta absoluta local. Inicializar el esquema del backend con `schematool`, configurar la URL JDBC en el servidor y arrancar `hive --service metastore`. En el `hive-site.xml` de Spark configurar `hive.metastore.uris=thrift://master:9083`, activar el catálogo Hive antes de crear la sesión y fijar `spark.sql.warehouse.dir` a una ubicación en HDFS. En la VM de la PC4 configurar un catálogo independiente y su propio *warehouse*. El backend guarda metadatos. HDFS guarda el contenido Parquet de las tablas. [Spark SQL y Hive Metastore](https://spark.apache.org/docs/3.5.8/sql-data-sources-hive-tables.html) · [Administración de Hive Metastore](https://hive.apache.org/docs/latest/admin/adminmanual-metastore-administration/)

Si la VM resulta demasiado ajustada para un servicio adicional, el metastore Hive embebido con Derby persistente permite probar el catálogo desde Spark SQL en sesiones secuenciales. Documentar el modo elegido. Mantener un solo proceso dueño del Derby de cada entorno y una ruta estable para el catálogo. En una aplicación Scala compilada usar `SparkSession.builder().enableHiveSupport()` antes de `getOrCreate()`. En `spark-shell` fijar `spark.sql.catalogImplementation=hive` desde el inicio.

**Prueba de aceptación.** Crear una base de prueba y una tabla Parquet, insertar filas y consultar el mismo catálogo desde una segunda sesión. Tras el ELT, ejecutar `SHOW DATABASES`, `SHOW TABLES IN sien`, `DESCRIBE DATABASE EXTENDED sien`, `DESCRIBE EXTENDED sien.nutricion_pt` y una consulta `SELECT` sobre la tabla definitiva. Mostrar `catalogImplementation=hive`, la ubicación `sien.db` y los archivos bajo dicha ubicación en el HDFS del clúster.

## 4. Ingesta automatizada y ELT

~~~mermaid
flowchart TD
    P["Ficha SIEN en la PNDA"] --> D["Driver Spark descubre el recurso y descarga el ZIP"]
    D --> C["CSV de Pt en staging HDFS"]
    C --> R["Spark escribe Parquet de extracción"]
    R --> S["Spark SQL registra y transforma las tablas"]
    M["Hive Metastore"] --- S
    S --> T["Tablas de sien.db en HDFS"]
    T --> Q["Consultas y modelos Scala"]
    Q --> O["JSON, métricas y gráficos"]
~~~

| Paso | Trabajo previsto | Evidencia que se guarda |
|---|---|---|
| **Extract** | Crear `ScrapeSien.scala` como aplicación Spark. En el driver leer HTML desde la URL principal con Jsoup, ubicar el recurso por título normalizado y año, seguir su página de recurso y resolver el enlace ZIP. Descargar por *streaming* y descomprimir al vuelo o en disco temporal. Elegir las entradas CSV bajo `Pt/` y copiar al *staging* HDFS. Validar que el recurso sea único y que el ZIP contenga los miembros esperados | Log con ficha, recurso localizado, URL resuelta, fecha de descarga, tamaño, SHA-256, CSV seleccionados y estado final |
| **Load** | Spark lee los CSV desde HDFS con opciones y esquema verificados, conserva valores de origen en columnas de texto cuando corresponda y añade nombre del archivo, lote y período. Escribe Parquet de extracción en `raw/pt/<lote>/`. El SQL registra `sien.raw_pt` como tabla externa Parquet. Publicar la ruta del lote tras completar y validar la escritura | Listado HDFS de CSV y Parquet, conteos por archivo y un `SELECT` desde `sien.raw_pt` |
| **Transform** | `elt_sien.sql` crea el esquema `sien` con ubicación `.../warehouse/sien.db`, registra la tabla cruda, normaliza, tipa, valida y escribe `sien.nutricion_pt` como Parquet administrado. Separar las filas rechazadas con su motivo y reportar el conteo. Crear vistas o tablas `sien.ml_regresion` y `sien.ml_clasificacion` con el split fijo | DDL y SQL versionados, reconciliación de conteos, esquema decimal, `DESCRIBE EXTENDED` y consultas sobre las tablas |
| **Consume** | Scala obtiene todos los datos para consultas y modelos con `spark.table("sien.ml_regresion")`, `spark.table("sien.ml_clasificacion")` o `spark.sql(...)`. El script de consultas SQL escribe resultados JSON por ítem. El benchmark usa una versión fijada del Parquet y del split en ambos entornos | JSON de cada consulta, predicciones, métricas, identificador de aplicación y manifiesto del lote |

Diseñar la ingesta con un modo piloto y un modo completo. El piloto debe recorrer la misma cadena con un CSV. La corrida completa selecciona todos los CSV de `Pt/`. Reutilizar un lote validado cuando coincidan el hash del ZIP y el alcance de ingesta. Si la PNDA no responde, dejar un estado de error en el log y conservar el lote verificado para el análisis. Medir la descarga aparte del benchmark de modelos porque depende de Internet. Si difieren los encabezados o su orden entre archivos, validar antes de leerlos juntos y normalizarlos por nombre.

**Modelo lógico para el segundo diagrama del informe.** Dibujar el recorrido `sien.raw_pt` → `sien.nutricion_pt` → `sien.ml_regresion` y `sien.ml_clasificacion`. Incluir granularidad, atributos y linaje. Relacionar `sien.rechazos_pt` con el lote y archivo de origen. Poner ubicaciones HDFS en el diagrama ELT. El diagrama de despliegue debe mostrar además NameNode/Spark Master/Metastore/driver y DataNode/Spark Worker en los hosts que correspondan.

## 5. Implementar y verificar los cuatro modelos

Para compilar las aplicaciones, comprobar la versión de Scala con `spark-shell --version` y usar la misma versión binaria en el proyecto. Empaquetar Jsoup con la aplicación de scraping. La API de Spark 3.5.8 ofrece `MultilayerPerceptronClassifier` y `LinearSVC` para clasificación. Mantener salida continua en los dos ejercicios de regresión. Hacer primero una prueba pequeña de cada implementación para confirmar el ajuste, las predicciones y la instrumentación. [Algoritmos de Spark 3.5.8](https://spark.apache.org/docs/3.5.8/ml-classification-regression.html)

| Modelo | Implementación viable en Scala/Spark | Gráfico que se entrega |
|---|---|---|
| **Q1 · MLP regresor** | Una capa oculta pequeña y una salida lineal. Distribuir cálculo de MSE y gradientes por partición, reducir sumas en Spark y actualizar pesos en el driver. Evaluar en kg, deshaciendo cualquier escala aplicada al objetivo | MSE de entrenamiento y, si se mide, validación por época |
| **Q2 · SVR lineal** | Ajustar un modelo lineal con regularización L2 y pérdida ε-insensible. Distribuir la suma de pérdidas y subgradientes y actualizar parámetros en el driver. Reportar ε, regularización y tasa de aprendizaje. La formulación lineal cumple el requisito de regresión basada en SVM sin añadir un kernel costoso | Objetivo regularizado de entrenamiento por iteración y, si se mide, MAE de validación |
| **Q3 · Random Forest** | Usar `RandomForestClassifier` con profundidad y número de árboles acotados para el piloto. Fijar semilla y documentar parámetros | Error de clasificación en entrenamiento y validación frente al número de árboles. Si se ajusta un bosque por punto, explicitarlo en el gráfico |
| **Q4 · KNN exacto** | Estandarizar variables con parámetros de entrenamiento. Difundir por `broadcast` una muestra acotada y fija del entrenamiento con ambas clases y distribuir las filas que se quieren clasificar. Calcular distancia euclídea, conservar los `k` vecinos más cercanos por consulta y definir desempate determinista | Error frente a `k`, medido en un conjunto interno separado de la referencia y reservado antes del test. En KNN el entrenamiento consiste en guardar la referencia |

Dividir de forma reproducible, por ejemplo 70/15/15, y guardar la asignación en el catálogo. Agrupar por ID anonimizado si identifica al mismo niño o, si no está publicado, usar un grupo documentado que limite la superposición, como establecimiento cuando el diccionario y la cobertura lo permitan. Confirmar que ambas clases estén presentes en cada split y reportar sus tamaños. Ajustar escalas y codificaciones sobre entrenamiento, elegir hiperparámetros con validación y evaluar una vez en prueba. Mantener las mismas filas para ambos modelos de cada tarea, la misma muestra KNN y las mismas particiones entre los dos entornos. Verificar que el MLP y el SVR predigan un valor continuo y que RF y KNN devuelvan una clase.

## 6. Ejecutar el benchmark y preparar las tablas

- **Misma carga.** Copiar la versión congelada de entrada y del split a la VM de la PC4, registrar sus tablas con el mismo esquema y verificar conteos, distribución de clases y un resumen/hash reproducible. Fijar código, versión, semilla, particiones, hiperparámetros y tamaño de entrada. Usar mismo tipo de soporte en ambos si es viable, idealmente HDFS distribuido frente a HDFS en una VM. Si PC4 usa disco local, documentar esa diferencia al interpretar tiempos.
- **Tiempo.** Hacer una corrida de calentamiento y apuntar a tres repeticiones medidas por modelo y entorno. Tomar la mediana y guardar valores individuales. Medir con reloj monotónico las fases de lectura/preparación, ajuste y predicción/métricas, y reportar el total con límites iguales. Forzar las acciones de Spark que consumen las predicciones, por ejemplo el cálculo de métricas y la escritura del resultado. Excluir descarga, gráficos y barridos de hiperparámetros del tiempo principal. Anotar latencias e intervalos de medición por app.
- **Recursos.** Capturar `htop` durante cada modelo en el master, ambos workers y la VM PC4, con CPU por procesador y memoria. Para los promedios registrar muestras con marcas de tiempo cada segundo en las VMs, por ejemplo `sar -u -P ALL 1` para CPU y `sar -r 1` para memoria. Usar la misma definición de CPU ocupada y de memoria utilizada en ambos entornos. Reportar CPU y memoria por nodo, más un resumen de clúster indicando sus denominadores. Sumar memoria media usada en MiB para medir consumo total y dividir por la capacidad total para expresar ocupación. Usar el tiempo global de pared para speedup. Mostrar tiempo de tareas por ejecutor como evidencia complementaria del paralelismo, sin sumarlos al tiempo global.
- **Interpretación.** Calcular `speedup = mediana(T_1_nodo) / mediana(T_clúster)`. Un valor mayor que 1 significa menor tiempo del clúster. Usar el event log para comprobar dónde se ejecutaron las tareas, distinguir tiempo de lectura/entrenamiento/predicción y atribuir diferencias observadas a datos, comunicación, *shuffle*, memoria o coste de arranque solo cuando haya evidencia. Las métricas predictivas se discuten por separado del tiempo.

| Tabla exigida | Filas y columnas mínimas |
|---|---|
| Rendimiento | Q1–Q4 por entorno con filas procesadas, tiempo mediano, speedup, CPU media y memoria media. Anexo por nodo con tiempo y recursos y capturas `htop` |
| Clasificación | Random Forest y KNN por entorno. Accuracy, precisión, recall y F1 de la clase positiva. Indicar clase positiva, su soporte y matriz de confusión |
| Regresión | MLP y SVR por entorno. RMSE y MAE en kg, MSE en kg² y R² |
| Clúster frente a un nodo | Por cada uno de los cuatro modelos, sus métricas lado a lado con diferencia clúster menos un nodo, tamaño de prueba y notas sobre variación numérica |

## 7. Empaquetar y preparar la demostración

| Requisito o entregable del examen | Archivo o evidencia prevista | Verificación final |
|---|---|---|
| Código Spark `.scala`, entradas y salidas | `ScrapeSien.scala`, implementación de Q1–Q4 y configuración de ejecución. Adjuntar esquema/split, muestra de entradas y rutas reproducibles. Adjuntar predicciones y métricas de ambas modalidades | Cada pregunta se identifica en código, informe, diapositivas y archivos de salida |
| JSON de consultas SQL | Un JSON identificable por consulta y entorno, generado mediante una consulta sobre el catálogo. Conservar `part-*.json` si se entrega el resultado Spark distribuido e incluir un JSON pequeño legible por consulta | Abrir y validar contenido, campos y recuento. Guardar el SELECT usado |
| Scraping y Parquet | Fuente Scala, manifiesto de ingesta, Parquet de extracción guardado en HDFS y copia de los Parquet para adjuntar según el aula. Adjuntar el ZIP original usado | Evidencia `hdfs dfs -ls -R` y lectura Spark sobre archivos. Log que vincula ZIP, CSV y Parquet |
| Spark SQL | `elt_sien.sql` con creación, registro/carga y transformación. Añadir `consultas_sien.sql` si se separan los SELECT del ELT | Puede ejecutarse con el perfil de clúster y el de una VM. El catálogo persiste entre sesiones |
| Gráficos | PNG o PDF por modelo y CSV con valores de las curvas | Ejes, unidades, conjunto evaluado y significado de cada curva |
| Informe y presentación | Plantillas del aula. El informe abre con implementación y capturas de cada paso, describe Metastore y ELT, incluye diagramas, fuentes, tablas y anexos. Informe y PPT identifican Q1–Q4, enuncian la pregunta, indican filas/columnas y código relevante e interpretan resultados | Revisar cada punto del enunciado y adjuntar los archivos obligatorios antes del cierre del aula virtual |
| Ejecución en vivo obligatoria | Arranque y catálogos probados antes de exponer. Lanzar una corrida corta reproducible en clúster y otra en la VM PC4. Mostrar trabajo efectivo, evidencias de los dos ejecutores en el clúster, consulta desde `sien.db` y archivos de salida | Ensayar ambas ejecuciones con sus rutas y comandos. Registrar tiempos completos con las corridas del benchmark |

**Orden de trabajo recomendado.** Primero HDFS y Spark Standalone en ambos workers. Luego, en paralelo si el equipo se reparte, validar una ingesta piloto y probar el catálogo en las dos modalidades. Después, completar ELT y congelar el split. Implementar primero un recorrido completo Q3 desde la base hasta el JSON, luego Q1, Q2 y Q4. Cerrar con el benchmark, gráficos y entrega. Registrar capturas desde el primer día.

**Guion de 12 minutos.** Usar 1 min para fuente y preguntas, 2 min para topología, Metastore y ELT, 3 min para consultas y métricas, 4 min para demostrar ambas ejecuciones y 1 min para explicar rendimiento. Queda 1 min de margen. En el aula, usar entradas pequeñas ya registradas en `sien.db` para la prueba en vivo y las mediciones completas para sustentar la comparación.

**Punto de partida.** Enciende `master`, `worker1` y `worker2`, comprueba espacio, resolución host-only y `hdfs dfsadmin -report`. El primer hito queda cerrado cuando dos DataNodes figuran vivos y una aplicación Spark muestra tareas procesadas en `worker1` y `worker2`. El segundo hito es un CSV descubierto automáticamente desde la PNDA, guardado como Parquet en HDFS y consultado desde `sien`.
