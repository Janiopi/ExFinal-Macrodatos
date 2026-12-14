const fs = require('node:fs');
const path = require('node:path');
const pptxgen = require('pptxgenjs');

const base = path.resolve(__dirname, '..', 'entrega');
const batch = process.argv[2] || 'final-2026i';
const runs = path.join(base, 'resultados', batch);
const pptx = new pptxgen();
pptx.layout = 'LAYOUT_WIDE';
pptx.lang = 'es-PE';
pptx.title = 'Estado nutricional infantil con Spark SQL y HDFS';
pptx.subject = 'Examen final CC531-A';
pptx.author = 'CC531-A';
pptx.theme = { headFontFace: 'Arial', bodyFontFace: 'Arial', lang: 'es-PE' };

const red = '9E100B';
const black = '22232B';
const grey = '505462';
const blue = '17667A';
const orange = 'BA5629';
const width = 13.333;
const height = 7.5;
const sheet = 'https://www.datosabiertos.gob.pe/node/27560/revisions';
const currentStudy = 'https://www.gob.pe/institucion/ins/informes-publicaciones/8663171-informe-gerencial-sien-his-ninos-primer-semestre-2026';
const study = 'https://cdn.www.gob.pe/uploads/document/file/7025536/6049896-informe-gerencial-sien-his-ninos-primer-semestre-2024-base-datos-his.pdf';

function text(slide, value, x, y, w, h, options = {}) {
  const { name, ...style } = options;
  slide.addText(value, { x, y, w, h, margin: 0, color: black, fontSize: 19,
    fontFace: 'Arial', valign: 'mid', ...style, objectName: name });
}

function slide(title, subtitle = '') {
  const s = pptx.addSlide();
  s.background = { color: 'FFFFFF' };
  s.addShape(pptx.ShapeType.rect, { x: width - .19, y: 0, w: .19, h: height,
    fill: { color: red }, line: { color: red } });
  text(s, title, .62, .48, 12, .54, { fontSize: 30, bold: true, color: red, name: 'Title' });
  if (subtitle) text(s, subtitle, .63, 1.16, 12, .52, { fontSize: 18, color: grey, name: 'Subtitle' });
  text(s, String(pptx._slides.length), 12.54, 7.05, .30, .24,
    { color: grey, align: 'right', fontSize: 10 });
  return s;
}

function note(s, lines, sources) {
  const entries = ['Notas', ...lines.map(line => '• ' + line)];
  if (sources.length) entries.push('', 'Fuentes', ...sources.map(source => '• ' + source));
  s.addNotes(entries);
}

function labeled(s, label, body, x, y, w) {
  text(s, label, x, y, w, .29, { bold: true, color: red, fontSize: 16, name: 'Panel heading' });
  text(s, body, x, y + .37, w, .77, { fontSize: 17, valign: 'top' });
}

function rectangle(s, label, x, y, w, h) {
  s.addShape(pptx.ShapeType.roundRect, { x, y, w, h, rectRadius: .13,
    fill: { color: 'F3F7F9' }, line: { color: '6C8793' }});
  text(s, label, x + .1, y + .06, w - .2, h - .12, { fontSize: 16, align: 'center' });
}

function arrow(s, x1, y1, x2, y2) {
  s.addShape(pptx.ShapeType.line, { x: Math.min(x1,x2), y: Math.min(y1,y2), w: Math.abs(x2-x1),
    h: Math.abs(y2-y1), flipV: (x2-x1)*(y2-y1) < 0,
    line: { color: '6C8793', width: 1.25, endArrowType: 'triangle' } });
}

function contain(image, x, y, w, h) {
  const png = fs.readFileSync(image);
  const iw = png.readUInt32BE(16);
  const ih = png.readUInt32BE(20);
  const scale = Math.min(w/iw, h/ih);
  return { x: x + (w - iw*scale)/2, y: y + (h - ih*scale)/2, w: iw*scale, h: ih*scale };
}

function table(s, head, rows, y, widths) {
  s.addTable([head.map(value => ({ text: value, options: { bold: true, color: 'FFFFFF',
    fill: '96130F', align: 'center' } })),
    ...rows.map((row, i) => row.map((value, j) => ({ text: String(value), options: {
      align: j < 2 ? 'left' : 'right', fill: i % 2 ? 'F2F5F6' : 'FFFFFF' }})))],
  { x: .63, y, colW: widths, rowH: .37, fontFace: 'Arial', fontSize: 15, color: black,
    border: { type: 'solid', color: 'CDD6D9', pt: .5 }, margin: .07, autoPage: false });
}

function records(model, profile, name) {
  const data = path.join(runs, profile, model, 'r1', 'modelo', name + '.jsonl');
  return fs.existsSync(data) ? fs.readFileSync(data, 'utf8').trim().split('\n').map(JSON.parse) : [];
}

function score(model, profile) {
  return records(model, profile, 'metricas')[0];
}

function format(value, digits = 3) {
  return value === undefined ? '—' : Number(value).toFixed(digits).replace('.', ',');
}

const cover = pptx.addSlide();
cover.background = { color: 'FFFFFF' };
for (const x of [0, width - .18]) cover.addShape(pptx.ShapeType.rect, { x, y: 0, w: .18, h: height,
  fill: { color: red }, line: { color: red } });
text(cover, 'Estado nutricional infantil\ncon Spark SQL y HDFS', .8, 1.08, 11.7, 1.72,
  { fontSize: 45, bold: true, align: 'center', color: red, name: 'Title' });
text(cover, 'CC531-A Análisis en Macrodatos', 1, 4.37, 11.33, .63,
  { fontSize: 26, bold: true, align: 'center', name: 'Subtitle' });
text(cover, 'Universidad Nacional de Ingeniería\nSIEN-HIS, primer semestre de 2026',
  1, 5.11, 11.33, .85, { fontSize: 20, align: 'center' });
note(cover, ['Exponer cuatro consultas sobre el mismo lote y contrastar el tiempo de ejecución de dos configuraciones.'], [sheet]);

const architecture = slide('Dos perfiles Spark en las mismas VMs',
  'La VM master ejecuta el driver en ambos perfiles');
rectangle(architecture, 'master\nSpark Master, driver, NameNode\nHive Metastore y Derby', 1.1, 2.02, 5.4, 1.0);
rectangle(architecture, 'worker1\nSpark Worker y DataNode', .62, 3.8, 3.03, .87);
rectangle(architecture, 'worker2\nSpark Worker y DataNode', 3.85, 3.8, 3.03, .87);
rectangle(architecture, 'master\nlocal[2] y Derby independiente', 7.55, 2.02, 4.85, 1.0);
rectangle(architecture, 'Disco local\nParquet de nutricion_pt', 7.55, 3.8, 4.85, .87);
arrow(architecture, 2.12, 3.03, 2.12, 3.79);
arrow(architecture, 5.35, 3.03, 5.35, 3.79);
arrow(architecture, 9.97, 3.03, 9.97, 3.79);
labeled(architecture, 'Clúster', 'Dos ejecutores de un núcleo y Parquet sobre HDFS.', .66, 5.38, 6);
labeled(architecture, 'Un nodo', 'Dos hilos en master y copia Parquet de 7,9 MB.', 7.55, 5.38, 4.8);
note(architecture, ['Los catálogos se reabrieron en aplicaciones separadas y las huellas SQL coincidieron.',
  'La comparación incorpora HDFS y disco local. La equivalencia con la VM de PC4 se deja al criterio docente.'],
['entrega/verificacion/catalogo-cluster.log', 'entrega/verificacion/catalogo-local.log']);

const extraction = slide('1 346 425 registros aceptados por el ELT',
  'INS/CENAN, SIEN-HIS de menores de cinco años, primer semestre de 2026');
const boxes = ['Ficha PNDA\nLote SIEN-HIS 2026-I', 'Anfitrión\nChrome + Playwright', 'master\nSCP, SHA-256 y CRC', 'Spark en clúster\nParquet en HDFS'];
boxes.forEach((label, index) => {
  rectangle(extraction, label, .64 + 3.16*index, 2.10, 2.65, 1.01);
  if (index > 0) arrow(extraction, .14 + 3.16*index, 2.6, .63 + 3.16*index, 2.6);
});
labeled(extraction, 'Extracción', 'HTTP 418 desde master. Chrome obtuvo 200 y descargó un ZIP con el mismo SHA-256.', .66, 3.8, 5.5);
labeled(extraction, 'Catálogo sien', 'nutricion_pt alimenta ml_regresion y ml_clasificacion. El ELT registró cero rechazos.', 6.93, 3.8, 5.45);
text(extraction, '925 505 train     203 666 validación     217 254 test     0 cruces de Renipress',
  .68, 5.45, 12, .55, { fontSize: 22, bold: true });
text(extraction, 'PNDA, ficha del recurso SIEN-HIS 2026-I', .68, 6.74, 10.5, .25,
  { fontSize: 11, color: grey, hyperlink: { url: sheet } });
note(extraction, ['Desde master, la ficha y el ZIP directo devolvieron HTTP 418. Playwright descargó el mismo lote en el anfitrión. El flujo envía el ZIP por SCP y ejecuta Spark para producir Parquet.', 'Se verificaron 29 CSV y 1 346 425 filas en el ZIP recién descargado. El Parquet mostrado corresponde a la corrida anterior. La nueva carga quedó pendiente por tiempo de espera de SSH.',
  'El INS publicó un informe gerencial del mismo semestre el 30 de setiembre de 2026. El informe 2024 aporta el antecedente de la serie.'], [sheet, currentStudy, study, 'entrega/evidencias/ingesta-zip.log']);

const models = [
  ['Q1', 'MLP de regresión', '¿Qué peso estima la red con edad, talla y sexo?',
    'ml_regresion · meses, centímetros y sexo binario',
    'Modelos.regress ajusta ocho unidades tanh y una salida lineal. Guarda MSE por época.',
    'Peso observado y peso estimado en kg.', 'Época', 'MSE (kg²)'],
  ['Q2', 'SVR lineal', '¿Qué peso estima el SVR con las mismas entradas?',
    'ml_regresion · meses, centímetros y sexo binario',
    'Modelos.gradient usa pérdida ε-insensible de 0,3 kg y regularización L2.',
    'Peso observado y estimado en kg. La curva representa el objetivo de entrenamiento.', 'Iteración', 'Objetivo'],
  ['Q3', 'Random Forest', '¿Qué registros clasifica el bosque como desnutrición crónica?',
    'ml_clasificacion · meses, kilogramos y sexo binario',
    'Modelos.forest ajusta bosques separados de 4, 8, 12 y 20 árboles. Selecciona por error de validación.',
    'Clase observada y predicha. Clase positiva igual a 1.', 'Árboles evaluados', 'Fracción de error'],
  ['Q4', 'KNN', '¿Qué registros clasifica KNN como desnutrición crónica?',
    'ml_clasificacion · meses, kilogramos y sexo binario',
    'Modelos.knn calcula distancias escaladas sobre 1 024 filas fijas de train.',
    'Clase observada y predicha. El k elegido minimiza el error de validación.', 'Vecinos evaluados', 'Error de validación'],
];

for (const [item, title, question, input, code, result, xlabel, ylabel] of models) {
  const s = slide(item + '  ' + title, question);
  const series = ['cluster', 'local'].flatMap(profile => {
    const curve = records(item, profile, 'curva');
    const label = profile === 'cluster' ? 'Clúster' : 'Local';
    const keys = item === 'Q3' ? ['entrenamiento', 'validacion'] :
      [item === 'Q4' ? 'validacion' : 'entrenamiento'];
    return curve.length ? keys.map(key => ({
      name: item === 'Q3' ? label + (key === 'validacion' ? ' valid.' : ' train') : label,
      labels: curve.map(row => String(row.paso)),
      values: curve.map(row => row[key]),
    })) : [];
  });
  if (series.length) {
    s.addChart(pptx.ChartType.line, series, { x: .65, y: 2.08, w: 7.82, h: 4.40,
      catAxisLabelFontFace: 'Arial', valAxisLabelFontFace: 'Arial', chartColors: [blue, orange, '6A4097', '509357'],
      showLegend: true, legendPos: 'b', legendFontFace: 'Arial', legendFontSize: 12,
      showMarker: true, markerSize: 4, lineSize: 2,
      valGridLine: { color: 'E2E9EB', size: 1 }, showCatAxisTitle: true, catAxisTitle: xlabel,
      showValAxisTitle: true, valAxisTitle: ylabel, catAxisTitleFontSize: 12, valAxisTitleFontSize: 12,
      showValue: false, valAxisLabelFormatCode: '0.00' });
  }
  labeled(s, 'Entradas SQL', input, 8.78, 2.06, 3.8);
  labeled(s, 'Código Scala', code, 8.78, 3.30, 3.8);
  labeled(s, 'Salida JSONL', result, 8.78, 4.76, 3.8);
  const row = score(item, 'cluster');
  const baseline = records(item, 'cluster', 'referencia')[0];
  const meta = records(item, 'cluster', 'ejecucion')[0];
  if (row) {
    const measure = item < 'Q3'
      ? ('RMSE clúster ' + format(row.rmse) + ' kg  ·  Media de train ' + format(baseline.rmse) + ' kg de RMSE')
      : ('Recall clúster ' + format(row.recall*100, 1) + ' %  ·  F1 ' + format(row.f1) +
         '  ·  Selección ' + meta.seleccion);
    text(s, measure, .75, 6.57, 12, .32, { fontSize: 14, color: grey });
  }
  const example = records(item, 'cluster', 'predicciones_muestra')[0];
  const cues = ['El split de test se usó después de congelar la selección.'];
  if (example) cues.push('Ejemplo de salida de test del clúster ' + JSON.stringify(example));
  note(s, cues,
  ['src/Modelos.scala', 'sql/vistas.sql', 'entrega/resultados/' + batch + '/']);
}

const results = slide('Métricas en el mismo conjunto de test',
  '217 254 filas por consulta y perfil');
const entries = items => items.flatMap(item => ['cluster', 'local'].map(profile => {
  const row = score(item, profile) || {};
  return [item, profile === 'cluster' ? 'Clúster' : 'Local', row];
}));
table(results, ['Regresión', 'Perfil', 'RMSE (kg)', 'MSE (kg²)', 'MAE (kg)', 'R²'],
  entries(['Q1', 'Q2']).map(([item, profile, row]) => [item, profile,
    ...['rmse','mse','mae','r2'].map(k => format(row[k]))]), 1.87, [1.65, 1.45, 2, 2, 2, 2]);
table(results, ['Clasificación', 'Perfil', 'Accuracy', 'Precisión', 'Recall', 'F1'],
  entries(['Q3', 'Q4']).map(([item, profile, row]) => [item, profile,
    ...['accuracy','precision','recall','f1'].map(k => format(row[k]))]), 4.12, [1.65, 1.45, 2, 2, 2, 2]);
const rf = score('Q3', 'cluster');
if (rf) text(results, 'Q3 en clúster     VP ' + rf.tp + '     FP ' + rf.fp + '     FN ' + rf.fn + '     VN ' + rf.tn,
  .68, 6.48, 11.9, .35, { fontSize: 16, color: grey });
note(results, ['Precisión, recall y F1 se refieren a desnutrición crónica.',
  'La clase mayoritaria obtuvo 84,62 % de accuracy y cero recall positivo.'],
['entrega/graficos/metricas.csv']);

const benchmark = slide('Rendimiento en clúster y en un nodo',
  'El speedup divide la mediana local entre la mediana del clúster');
const csv = path.join(base, 'graficos', 'speedup.csv');
if (fs.existsSync(csv)) {
  const rows = fs.readFileSync(csv, 'utf8').trim().split(/\r?\n/).slice(1).map(line => {
    const [item, clusterN, localN, cluster, local, speedup] = line.split(',');
    return [item, clusterN + ' / ' + localN, format(cluster, 2), format(local, 2), format(speedup, 2) + '×'];
  });
  table(benchmark, ['Consulta', 'Rep. C / L', 'Clúster (s)', 'Local (s)', 'Speedup'], rows,
    2.00, [2.04, 2.16, 2.6, 2.6, 2.18]);
}
const monitor = path.join(base, 'graficos', 'monitor-cpu-q3.png');
if (fs.existsSync(monitor)) benchmark.addImage({ path: monitor, ...contain(monitor, .61, 4.28, 6.3, 2.55) });
labeled(benchmark, 'Ventana medida', 'Preparación, ajuste y evaluación. Registros Spark por ejecutor y CPU por vCPU.',
  7.58, 4.62, 4.6);
note(benchmark, ['La descarga, el inicio de Spark y la escritura final quedaron fuera del tiempo del modelo.',
  'La comparación incorpora almacenamiento, programación de tareas y comunicación entre VMs.'],
['entrega/graficos/speedup.csv', 'entrega/graficos/recursos.csv', 'entrega/graficos/ejecutores.csv']);

const demo = slide('Demo de la misma consulta en ambos perfiles', 'Hasta 12 minutos de sustentación');
labeled(demo, 'Clúster', 'scripts/perfil.sh cluster Catalogo demo\nAbrir Spark Master y mostrar worker1 y worker2.', .72, 2.05, 5.97);
labeled(demo, 'Un nodo', 'scripts/perfil.sh local Catalogo demo\nMostrar el driver en master y la ubicación file: del Parquet.', 7.0, 2.05, 5.6);
const htop = path.join(base, 'evidencias', 'monitores', 'cluster-worker1.png');
if (fs.existsSync(htop)) demo.addImage({ path: htop, ...contain(htop, .7, 3.45, 5.95, 3.15) });
const localHtop = path.join(base, 'evidencias', 'monitores', 'local-master.png');
if (fs.existsSync(localHtop)) demo.addImage({ path: localHtop, ...contain(localHtop, 6.95, 3.45, 5.85, 3.15) });
note(demo, ['0–2 min arquitectura y ELT. 2–5 min modelos y resultados. 5–8½ min consulta en ambos perfiles.',
  '8½–12 min eventos de Spark, recursos y lectura del speedup.'], ['README.md', 'entrega/eventos/']);

pptx.writeFile({ fileName: path.join(base, 'presentacion', 'Sustentacion-CC531A.pptx') });
