# Final CC531-A · SIEN-HIS 2026-I

El driver se ejecuta en `master` en ambos perfiles. `cluster` usa Spark Standalone, dos workers y tablas Parquet en HDFS. `local` usa `local[2]` con Derby independiente y copia local de `sien.nutricion_pt`. Si no caben el Parquet y la reserva de 512 MiB, el perfil se registra como `local-hdfs-distribuido`. La comparación incorpora el almacenamiento y reutiliza la VM `master` como entorno de un solo nodo. La equivalencia con la VM de PC4 queda sujeta al criterio docente.

## Preparar los datos y los catálogos

Ejecutar en `master` con Java 11, Spark 3.5.8, Hadoop, Python 3 y SSH a los dos workers. Los valores predeterminados apuntan a la instalación del laboratorio. Se pueden cambiar `SPARK_HOME`, `HADOOP_HOME`, `HADOOP_CONF_DIR`, `SIEN_RUN_ROOT` y `SIEN_HDFS`. Para reproducir la extracción y el ELT, escoger un prefijo HDFS y un directorio de ejecución nuevos. Para consultar la instalación ya preparada, conservar los valores predeterminados.

```bash
scripts/compilar.sh
scripts/ingesta.sh 2>&1 | tee ingesta-automatica.log
# Si la ficha devuelve 418, usar esta entrada de respaldo
scripts/ingesta.sh --zip /ruta/al/sien-2026-I.zip 2>&1 | tee ingesta-zip.log
scripts/perfil.sh cluster Catalogo elt "$PWD/sql/elt_sien.sql" "$PWD/sql/vistas.sql" \
  "${SIEN_HDFS:-hdfs://master:9000/user/master/cc531-final}/raw-pt"
scripts/perfil.sh cluster Catalogo verificar > catalogo-cluster.log 2>&1
scripts/preparar-local.sh
scripts/perfil.sh local Catalogo verificar > catalogo-local.log 2>&1
diff -u <(grep -E '^\|(train|validation|test)' catalogo-cluster.log) \
        <(grep -E '^\|(train|validation|test)' catalogo-local.log)
```

La [ficha oficial de INS/CENAN](https://www.datosabiertos.gob.pe/dataset/sien-sistema-de-informaci%C3%B3n-del-estado-nutricional-de-ni%C3%B1os-y-gestantes-per%C3%BA-inscenan) lista el recurso de menores de cinco años del primer semestre de 2026. La corrida sin ZIP devolvió HTTP 418 desde `master`. El registro está en `entrega/evidencias/ingesta-automatica-master.log`. El enlace directo del ZIP también devolvió 418 y quedó en `entrega/evidencias/http-recurso-zip.log`. El respaldo se validó por CRC y SHA-256. El Parquet crudo y el warehouse quedaron en `/user/master/cc531-final` en HDFS.

## Descarga desde el anfitrión con Chrome

Si el cliente HTTP recibe 418, se puede usar Chrome con Playwright desde el anfitrión. El script abre la ficha pública y selecciona el enlace del lote 2026-I. Ejecutar desde la raíz del proyecto con Chrome y Node.js instalados.

```bash
npm ci
scripts/ingesta-anfitrion.sh /tmp/sien-2026-I-corrida
```

El directorio conserva el ZIP y el log para reintentar si falla SSH. Para el lote ya auditado se esperan 29 CSV en `Pt/`, 1 346 425 filas y el SHA-256 registrado en `entrega/evidencias/auditoria.txt`.

## Modelos y medición

```bash
scripts/benchmark.sh final-2026i 3
python3 scripts/consolidar.py entrega/resultados/final-2026i entrega/eventos entrega/graficos
```

El segundo argumento indica hasta tres repeticiones medidas por perfil y modelo. Los argumentos siguientes permiten seleccionar modelos, por ejemplo `Q3 Q4`. Los tiempos usan reloj monotónico y cubren preparación con una acción, ajuste y validación, y métricas de test. Se excluyen el arranque de Spark y la escritura final de JSON. Los monitores muestrean por segundo en toda la aplicación. Spark registra el tiempo acumulado de tareas exitosas por ejecutor. La ordenación de precisión de punto flotante puede variar entre JVM y particiones.

| Ítem | Vista y entradas | Selección y salida |
|---|---|---|
| Q1 | `ml_regresion` · edad en meses, talla, sexo | MLP `3 → 8 tanh → 1 lineal`, 24 épocas, mínimo MSE de validación. Peso en kg. |
| Q2 | `ml_regresion` · edad en meses, talla, sexo | SVR lineal, ε de 0,3 kg, λ de 0,01, 24 iteraciones, mínimo MSE de validación. Peso en kg. |
| Q3 | `ml_clasificacion` · edad en meses, peso, sexo | Random Forest de profundidad 5, 4/8/12/20 árboles, mínimo error de validación. Normal (0) o D. crónica (1). |
| Q4 | `ml_clasificacion` · edad en meses, peso, sexo | Distancia euclídea estandarizada y referencia fija de 1 024 filas de train. Candidatos k de 1/3/5/9/15. Normal (0) o D. crónica (1). |

Las cuatro consultas están en `src/Modelos.scala`. Cada aplicación conserva métricas, referencia, curva y muestras JSONL, además de las predicciones completas comprimidas. `medida` significa talla en Q1/Q2 y peso en Q3/Q4. En clasificación, precisión, recall y F1 se calculan para D. crónica y toman cero con denominador cero. Los empates de selección favorecen el menor número de árboles o vecinos. Las transformaciones se ajustan con train y los parámetros se congelan antes de evaluar test. Renipress se usa para separar y ordenar filas, fuera de las features.

## Predicciones completas en JSONL

La [carpeta de predicciones](entrega/resultados/predicciones/) contiene ocho archivos sin comprimir, uno por modelo y perfil. Cada archivo reúne las 217 254 predicciones de la primera repetición medida (`r1`). Las partes comprimidas de las 32 corridas siguen disponibles en `entrega/resultados/final-2026i/`.

## Sustentación en 12 minutos

| Tiempo | Evidencia |
|---|---|
| 0:00–2:00 | Arquitectura de las tres VMs, HDFS, catálogos y flujo ELT. Mostrar HTTP 418 y el manifiesto del ZIP validado. |
| 2:00–5:00 | Q1–Q4, columnas, curvas de validación y salida de test. Mostrar las referencias y la matriz de confusión. |
| 5:00–8:30 | Ejecutar el mismo comando `Catalogo demo` en ambos perfiles. Mostrar la ubicación de Parquet y los conteos. |
| 8:30–11:30 | Mostrar tareas por worker, capturas SSH, tiempo mediano y speedup. Explicar que el disco también cambia entre perfiles. |
| 11:30–12:00 | Resumir límites del split y del protocolo. |

```bash
scripts/perfil.sh cluster Catalogo demo
scripts/perfil.sh local Catalogo demo
```

Abrir Spark Master en `http://master:8080` desde la red del laboratorio durante la primera consulta. En modo local, el registro de Spark identifica al driver de `master` como ejecutor. Las consultas anteriores vuelven a abrir Derby y verifican la separación por Renipress.

## Exportar y auditar el paquete

Desde el anfitrión, el comando siguiente reúne la copia del Parquet de HDFS, predicciones completas y evidencias en `entrega/`. Ejecutarlo después de las mediciones. Se puede usar una sesión SSH ya configurada.

```bash
ssh master@192.168.56.10 'cd ~/cc531-final && scripts/exportar.sh final-2026i' | tar xf - -C entrega
python3 scripts/consolidar.py entrega/resultados/final-2026i entrega/eventos entrega/graficos
python3 scripts/tablas-informe.py entrega/graficos entrega/resultados-informe.tex
(cd entrega && pdflatex -interaction=nonstopmode -halt-on-error informe.tex)
python3 scripts/auditar.py entrega final-2026i --repeticiones 3
```

`consolidar.py` usa Gnuplot. El generador de la presentación usa PptxGenJS y conserva gráficos y tablas editables. El informe usa LaTeX y el esquema gráfico de la presentación toma como referencia la PC4.

## Verificar la entrega versionada

Con Git LFS instalado, ejecutar `git lfs pull` tras clonar para descargar el ZIP final. El archivo conserva la entrega original, incluida la versión del código y de la documentación que se empaquetó entonces.

```bash
printf '%s  %s\n' 51e83ab488d4e5c3b60a2664244390b3a5addef9a233f09f765499456ed8a62c CC531A-SIEN-HIS-2026-I.zip | sha256sum -c -
unzip -tq CC531A-SIEN-HIS-2026-I.zip
python3 scripts/auditar.py entrega final-2026i --repeticiones 3
```

La auditoría requiere Python 3.11 o posterior y coteja las métricas con las predicciones completas. Para reproducir los CSV, las curvas, las tablas y los documentos sin sobrescribir la entrega guardada, usar una copia temporal. Se requieren Gnuplot, pdfLaTeX con Babel para español y Node.js 22. Se puede usar Graphviz para regenerar los diagramas a partir de los archivos DOT.

```bash
out=$(mktemp -d)
cp -a entrega scripts package.json package-lock.json "$out/"
(
  cd "$out" || exit
  python3 scripts/consolidar.py entrega/resultados/final-2026i entrega/eventos entrega/graficos &&
  python3 scripts/tablas-informe.py entrega/graficos entrega/resultados-informe.tex &&
  npm ci &&
  node scripts/presentacion.cjs final-2026i &&
  (cd entrega && pdflatex -interaction=nonstopmode -halt-on-error informe.tex)
)
```

La regeneración usa los registros históricos de Spark. Para medir tiempos nuevos, ejecutar el benchmark en el laboratorio Spark/HDFS.
