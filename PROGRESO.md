# Checklist del examen final CC531-A

Requisitos del [enunciado](Finalcc531_262.pdf) y estado del proyecto SIEN-HIS 2026-I. Al cerrar una tarea, marca `[x]` y añade el enlace a la evidencia si corresponde.

## Pendientes

- [ ] Demostrar la ingesta automática desde la PNDA hasta Parquet en HDFS. Chrome con Playwright descargó el ZIP desde la ficha oficial. El SHA-256 coincide con el lote auditado y la validación local confirmó 29 CSV de `Pt/` y 1 346 425 filas. El comando del anfitrión validó el ZIP, pero SCP agotó el tiempo de espera al conectar a `master`. Falta generar y verificar el Parquet de esta corrida. [Comando de ingesta](scripts/ingesta-anfitrion.sh) · [Procedimiento](README.md#descarga-desde-el-anfitrión-con-chrome)
- [ ] Incorporar o referenciar en el informe las capturas de cada paso de configuración y las capturas de ejecución de Q1, Q2 y Q4. [Evidencias](entrega/evidencias)
- [ ] Verificar las plantillas oficiales del informe y la presentación, y la correspondencia de las versiones de Spark y Hadoop con las de clase.
- [ ] Explicar por consulta los resultados de tiempo y speedup con las mediciones disponibles, considerando el almacenamiento de cada perfil. [Tablas](entrega/resultados-informe.tex)
- [ ] Actualizar el informe, la presentación y el ZIP según los cambios que correspondan, y volver a auditar el paquete.
- [ ] Confirmar el máximo de tres integrantes y presentar los entregables dentro del plazo del aula virtual.
- [ ] Mostrar en vivo la ejecución distribuida y de un solo nodo dentro de los 12 minutos de sustentación. [Guion](README.md#sustentación-en-12-minutos)
- [ ] Resolver las seis preguntas individuales de teoría en el laboratorio.

## Completadas

- [x] Documentar la descarga con Playwright, el HTTP 418 desde el maestro y el flujo hacia HDFS en el informe, la presentación y el diagrama. [Diagrama](entrega/graficos/elt.pdf)

- [x] Confirmar la equivalencia del perfil de un solo nodo con PC4. Marcada como completada por indicación del usuario.
- [x] Completar la ficha del dataset SIEN-HIS 2026-I. Marcada como completada por indicación del usuario.
- [x] Implementar Spark con HDFS en un maestro y dos workers. [Ejecución](entrega/verificacion/demo-tareas.txt)
- [x] Configurar los catálogos Hive Metastore en ambos perfiles y documentar la arquitectura, el flujo ELT y el modelo lógico. [Informe](entrega/informe.pdf)
- [x] Implementar el script de ingesta y ejecutar el ELT con el ZIP validado. Se conservan el dataset y los Parquet resultantes. [Datos](entrega/datos) · [SQL](sql/elt_sien.sql)
- [x] Ejecutar Q1 MLP, Q2 SVR, Q3 Random Forest y Q4 KNN en ambos perfiles. Adjuntar entradas y salidas JSON. [Scala](src/Modelos.scala) · [Resultados](entrega/resultados)
- [x] Generar las tablas de métricas, tiempos, speedup, CPU y RAM, y guardar los gráficos de entrenamiento o validación y las capturas de recursos. [Gráficos](entrega/graficos) · [Monitores](entrega/evidencias/monitores)
- [x] Generar el informe y la presentación, empaquetar los entregables actuales y verificar el ZIP y las 32 corridas registradas. [Presentación](entrega/presentacion/Sustentacion-CC531A.pptx) · [ZIP](CC531A-SIEN-HIS-2026-I.zip) · [Auditoría](entrega/evidencias/auditoria.txt)
