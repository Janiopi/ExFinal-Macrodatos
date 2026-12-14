# Plan para Codex · Final CC531-A · SIEN-HIS

## Encargo

Continúa la parte práctica del examen final de Análisis en Macrodatos desde la instalación existente. Trabaja desde Pop!_OS, usa SSH para operar las VMs y guarda en el proyecto el código, los comandos reproducibles, las mediciones y el informe. Lee primero el PDF del examen. Pasa de la verificación inicial a la implementación y a las corridas que puedas ejecutar. Si falta acceso a una VM o a un servicio externo, completa las fases independientes y deja evidencia del bloqueo.

Usa las plantillas del aula para el informe y la presentación. Adjunta al proyecto el PDF del examen, las plantillas disponibles y las capturas del equipo. Confirma en el aula la fecha de entrega. La teoría individual de 6 puntos se rinde presencialmente. Este plan cubre la práctica de 14 puntos y la exposición de hasta 12 minutos.

## 1. Punto de partida verificado

| Elemento | Estado que debes preservar |
|---|---|
| Host y VMs | Pop!_OS con VirtualBox. Tres VMs Ubuntu, 2 vCPU y 2 GiB cada una. Red host-only para el clúster y NAT para salida a Internet. |
| Master y workers | `master` en `192.168.56.10`, `worker1` en `192.168.56.11`, `worker2` en `192.168.56.12`. SSH confirmado hacia `master@192.168.56.10` desde Pop!_OS. Verifica las cuentas y el acceso a los demás nodos antes de automatizarlos. (las contraseñas son el nombre de usuario, estas vms fueron creadas para fines didácticos, no hay problema con la seguridad) |
| Servicios | Spark 3.5.8 en `/opt/spark`, Scala 2.12.18 y Java 11. Spark Standalone en `spark://master:7077` y HDFS en `hdfs://master:9000`. Hadoop en `/opt/hadoop`. Confirma la versión efectiva. El NameNode y el Spark Master están en `master`. Cada worker aloja un DataNode y un Spark Worker. |
| Evidencia de infraestructura | Prueba Spark con 17 tareas completadas, 10 en `worker1` y 7 en `worker2`, sin fallas. Prueba HDFS con bloque sano, dos réplicas vivas y conteo de 3 filas desde Spark. Los workers se recuperaron de un fallo de espacio tras ampliar el volumen LVM. Comprueba el espacio actual antes de medir. |
| Catálogo | Hive Metastore embebido con Derby persistente. Inicia el proceso Spark SQL como `master` desde `/home/master/cc531-catalogo`, donde está `metastore_db`. Warehouse en `hdfs://master:9000/user/master/cc531-warehouse`. Ya se consultó una tabla de prueba en una segunda sesión. Mantén una aplicación dueña del catálogo Derby cada vez. Conserva este catálogo y comprueba si los materiales del curso piden un servicio Thrift adicional. |
| ZIP y staging | `/home/master/cc531-catalogo/sien-2026-I.zip`, verificado con `zipfile`. La PNDA respondió HTTP 418 desde `master` tanto para la ficha como para el ZIP. El ZIP usado llegó desde Pop!_OS por SCP. El staging completo es `hdfs:///user/master/sien/staging/2026-I/pt-completo`, con 29 CSV y 403.9 MiB. La correspondencia `pt-01.csv` … `pt-29.csv` con entradas del ZIP quedó en la salida de la carga. |
| Tablas y vistas | `sien.raw_pt` tiene 1 346 425 filas, 29 orígenes y 36 913 filas del piloto Amazonas. `sien.nutricion_pt` tiene 1 346 425 filas tipadas y el split. Ya existen `sien.ml_regresion` y `sien.ml_clasificacion`. Se verificaron los conteos de clasificación. |
| Modelos | Se propuso una primera corrida de Random Forest. Aún no hay salida verificada de entrenamiento, predicción, benchmark ni gráficos. |
| Entorno PC4 | Estado por verificar. Localiza la VM de un nodo, su acceso SSH, versiones, recursos y catálogo. Usa su perfil para la comparación y documenta cualquier diferencia de almacenamiento o recursos. |

| Split fijo por Renipress | Filas | Establecimientos | Normal | D. Crónica |
|---|---:|---:|---:|---:|
| train | 925 505 | 5 984 | 780 689 | 144 816 |
| validation | 203 666 | 1 298 | 170 896 | 32 770 |
| test | 217 254 | 1 269 | 183 834 | 33 420 |

Se verificó que cero establecimientos aparecen en más de un split. Conservar la asignación existente `pmod(xxhash64(renipress), 100)` con cortes 70 y 85. Usar el mismo Parquet y el mismo split en ambos entornos. La separación está verificada por establecimiento. La posible repetición de un niño entre establecimientos queda como limitación.

### Verificación inicial desde Pop!_OS

```bash
ssh master@192.168.56.10 'id -un; hostname; jps; df -h /opt /home/master; hdfs dfsadmin -report -live'
```

Localiza los logs y las herramientas de medición en los nodos. Algunos logs de Hadoop están en `/opt/hadoop/runtime/cluster/logs`. Usa el directorio del proyecto y rutas de salida nuevas para cada corrida. Preserva HDFS, el catálogo, los VDI y las capturas. Si una operación requiere credenciales, acceso a la VM PC4 o cambios destructivos, solicita únicamente esa autorización y continúa lo independiente. Conserva el ZIP y los microdatos en el entorno de trabajo. Usa muestras sin identificadores o agregados para documentar resultados.

## 2. Convertir la ejecución manual en código reproducible

Organiza un proyecto pequeño con `README.md`, fuentes Scala, `sql/elt_sien.sql`, scripts de ejecución y carpetas para salidas, mediciones y evidencias. Mantén configurables el host SSH, el modo de ejecución y las rutas. Registra en el README qué comando ejecuta cada etapa y cómo recuperar los resultados. Usa un JAR compilado para Scala 2.12 y Spark 3.5.8, o una vía de ejecución Scala no interactiva que funcione igual en los dos entornos. Evita depender del historial de `spark-shell`.

- **Perfil clúster.** Ejecuta el driver en `master` desde `/home/master/cc531-catalogo`, con Spark Standalone en modo client, `spark.driver.host=master`, catálogo Hive y warehouse HDFS. Configuración inicial comprobada con driver y ejecutor de 512 MiB, un núcleo por ejecutor y dos núcleos de ejecutor totales. Verifica tareas en ambos hosts. Guarda los event logs en un directorio escribible y registra el ID de cada aplicación.
- **Perfil PC4.** Ejecuta la aplicación en la VM de un nodo con su propio catálogo persistente y con el paralelismo declarado. Si tiene dos vCPU, `local[2]` permite comparar con dos núcleos de ejecutor totales en el clúster. Si utiliza disco local frente a HDFS, registra esa diferencia e interprétala como parte de la comparación. Verifica el catálogo en una segunda sesión.
- **Ingesta de PNDA.** Implementa la fuente Scala que recibe la ficha principal del SIEN, encuentra el recurso por título y período, resuelve el enlace, valida el ZIP y extrae los CSV de `Pt/`. Usa Spark para leerlos desde HDFS y escribir Parquet. Busca una vía oficial documentada para resolver el 418. Registra HTTP, fuente, fecha, SHA-256, tamaño y manifiesto de miembros. Permite arrancar desde el ZIP local validado para repetir las pruebas. Marca ese modo en cada log. Si la vía oficial sigue bloqueada, conserva el error y el código y deja el acceso automatizado como pendiente. El modo local sirve al ELT y los modelos.
- **ELT.** Entrega `elt_sien.sql` con creación de `sien`, registro o carga de la entrada Parquet, tipado, tabla validada y vistas ML. Conserva `archivo_origen`. Mantén el código Renipress como texto y edad en meses con decimales. Usa el significado y las unidades que confirme el diccionario oficial. Repite los controles de tipos, edad, origen, categorías y separación por establecimiento. Registra los rechazos por fila y motivo si los hay. En el lote existente, los controles ejecutados no encontraron nulos de conversión en edad, peso o talla, edades fuera de 0 a menos de 60 meses ni Renipress vacío. En una reejecución limpia, comprueba que aceptadas más rechazadas coincide con la cruda. Al operar sobre las tablas existentes, verifica su contenido antes de reutilizarlas y usa nombres o rutas de prueba para ensayar cambios.
- **Copia de referencia.** Registra la huella del lote, esquema, conteos por split y clase y lista de archivos Parquet. Lleva la misma versión a PC4, registra sus tablas y repite los controles antes del benchmark.

## 3. Implementar las cuatro consultas y ejecutar los experimentos

| Ítem | Pregunta y entradas | Implementación inicial |
|---|---|---|
| Q1 · MLP regresor | ¿Qué peso estima el modelo a partir de edad decimal, talla y sexo? Datos de `sien.ml_regresion`. | Implementa una red pequeña en Scala con capa oculta, salida lineal y gradientes agregados por partición. Guarda MSE por época y devuelve predicciones en la unidad original del peso. |
| Q2 · SVR | ¿Qué peso estima una regresión de vectores de soporte con las mismas entradas? | Implementa SVR lineal con regularización L2 y pérdida ε-insensible. Agrega pérdida y gradientes o subgradientes mediante Spark. Documenta la variante y guarda el objetivo por iteración. |
| Q3 · Random Forest | ¿Qué registros clasifica el bosque como desnutrición crónica con edad, peso y sexo? Datos de `sien.ml_clasificacion`. | Usa `RandomForestClassifier`. Primera corrida sugerida con 12 árboles, profundidad 5, memoria de histogramas 64 MiB y semilla 531. Revisa la matriz de confusión antes de fijar parámetros. |
| Q4 · KNN | ¿Qué registros clasifica KNN según sus vecinos en esas mismas variables? | Usa distancia euclídea tras escalar con parámetros de entrenamiento. Prueba búsqueda exacta sobre una referencia acotada y reproducible de entrenamiento, difundida a las particiones, con top-k local acotado. Mide coste antes de escalar y registra explícitamente qué referencia se usó. |

- Comienza con Q3 de punta a punta en el clúster y luego en PC4. Pasa a Q1, Q2 y Q4 con la misma interfaz. Prueba las implementaciones propias en datos pequeños con distancias, predicciones o pérdidas comprobables antes de correr el SIEN.
- Usa exclusivamente las entradas de cada vista para construir features. En regresión evita variables derivadas del peso. En clasificación evita talla, puntaje ZTE y otros campos que reproduzcan el diagnóstico. `0.0` representa Normal y `1.0` representa D. Crónica. Ajusta transformaciones y elige hiperparámetros en entrenamiento y validación. Reserva test para la evaluación final con configuración congelada.
- Genera curvas MLP y SVR con sus pérdidas reales. Para Random Forest registra error de entrenamiento y validación según la cantidad de árboles y explica si cada punto es un ajuste separado. Para KNN representa error frente a k usando validación y una referencia fija. Describe el eje de cada gráfico.
- Por cada ítem, conserva consultas de Spark SQL que produzcan JSON identificables, más predicciones y métricas agregadas. Incluye parámetros, esquema y muestras reproducibles de entradas y salidas. Conserva un ejemplo JSON legible además de la salida distribuida si corresponde.
- Calcula accuracy, precisión, recall y F1 para la clase positiva, con la matriz y la regla para divisiones por cero. Para regresión calcula RMSE, MSE, MAE y R² en la escala original. Presenta por separado los resultados de ambos entornos e incluye una tabla comparativa por modelo. Usa como referencia el clasificador mayoritario y, para regresión, la media de entrenamiento.

## 4. Medir y verificar

1. Fija lote, código, features, hiperparámetros, particiones, semilla, muestra KNN y política de caché. Verifica tamaños de entrada y de prueba en ambas modalidades.
2. Ejecuta una corrida de calentamiento y apunta a tres repeticiones medidas por modelo y entorno. Si hay menos repeticiones, registra cuántas. Usa reloj monotónico y mide las mismas fases. Fuerza la ejecución de las predicciones y métricas con acciones Spark. Registra separadamente lectura y preparación, entrenamiento o construcción de referencia, predicción y métricas. Mantén la descarga fuera del tiempo de los modelos.
3. Registra por segundo CPU por vCPU y memoria por VM con una herramienta disponible, por ejemplo `sar`, y guarda capturas de `htop` durante trabajos en clúster y PC4. Usa marcas de tiempo y sincroniza el intervalo con cada corrida. Guarda los tiempos por ejecutor y nodo desde los eventos Spark. Para el speedup usa el tiempo de pared, con `mediana(T_1_nodo) / mediana(T_clúster)`. Indica cómo agregaste CPU y memoria.
4. Guarda un manifiesto por ejecución con modo, app ID, versión del código, lote, conteos, tiempos, uso de recursos y estado. Revisa fallas, valores faltantes y resultados inesperados antes de consolidar. Sustenta las explicaciones con indicadores observados como shuffle, I/O, tareas por nodo o tamaño de la carga.

## 5. Entrega y criterio de cierre

| Requisito | Evidencia que debe quedar |
|---|---|
| Implementación del clúster y VM PC4 | Sección inicial del informe, diagramas, versiones, configuración y capturas de cada etapa, incluyendo HDFS, Spark, Metastore y persistencia del catálogo. |
| Fuente e investigación | Ficha, fecha de publicación del recurso, período, diccionario y referencias al SIEN en informe y PPT. Diferencia las publicaciones de años previos del ZIP de 2026-I. |
| Scraping y ELT | Fuente Scala, SQL de creación, carga y transformación, diagramas de arquitectura, extracción y modelo lógico, logs, manifiesto, Parquet en HDFS y evidencias de funcionamiento de la base. Registra el estado del requisito de extracción automatizada en la entrega. |
| Cuatro consultas | Código Scala y SQL, tabla de métricas por tarea, tabla comparativa de ambos entornos, gráficos de pérdida o error, entradas y salidas, JSON por consulta. Identifica Q1–Q4 en informe y PPT con pregunta, columnas, código relevante y lectura de resultados. |
| Benchmark | Tiempos, speedup, CPU y memoria medias, logs por nodo y capturas de uso en paralelo con los tiempos de cada caso. |
| Entrega obligatoria | Informe y PPT con plantillas del aula, código, SQL, JSON, datos utilizados y Parquet conforme al medio de entrega. Ensaya dos ejecuciones en vivo. |
| Demo de hasta 12 min | 1 min para fuente y preguntas, 2 min para arquitectura y ELT, 3 min para métodos y métricas, 4 min para ejecutar en ambos entornos, 1 min para rendimiento y 1 min de margen. Usa una carga corta reproducible para la demo y las corridas completas para sustentar resultados. |

**Orden de ejecución.** Inventario y comprobación de accesos → proyecto reproducible y Q3 de punta a punta → preparación de PC4 y automatización de mediciones → Q1, Q2 y Q4 → benchmark → informe, PPT y ensayo. Trabaja sobre la vía oficial de ingesta en paralelo si el acceso está bloqueado. Termina con una matriz de requisitos que muestre evidencia real, ubicación y estado de cada entregable.

## Fuentes y documentos de partida

- Enunciado adjunto `Finalcc531_262(1).pdf`, guía `GuiaSpark.pdf`, plantillas del aula y capturas del equipo.
- [Ficha oficial SIEN en PNDA](https://www.datosabiertos.gob.pe/dataset/sien-sistema-de-informaci%C3%B3n-del-estado-nutricional-de-ni%C3%B1os-y-gestantes-per%C3%BA-inscenan)
- [Recurso de menores de cinco años, 2026-I](https://www.datosabiertos.gob.pe/node/27560). La ficha registró el recurso el 27 de agosto de 2026.
- [Diccionarios SIEN 2012–2026](https://www.datosabiertos.gob.pe/dataset/sien-sistema-de-informaci%C3%B3n-del-estado-nutricional-de-ni%C3%B1os-y-gestantes-per%C3%BA-inscenan-40)
- [Boletín del INS, SIEN-HIS 2024](https://boletin.ins.gob.pe/numeros/2025/31-1/vigilancia-nutricional-sistema-informacion-estado-nutricional-ninos/)
- [Informe gerencial SIEN-HIS Niños 2025](https://www.gob.pe/institucion/ins/informes-publicaciones/8074913-informe-gerencial-sien-his-ninos-2025)
