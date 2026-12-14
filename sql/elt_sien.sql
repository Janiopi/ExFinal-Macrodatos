CREATE DATABASE IF NOT EXISTS sien;

CREATE TABLE sien.raw_pt USING PARQUET LOCATION '${RAW}';

CREATE OR REPLACE TEMP VIEW tipado AS
SELECT archivo_origen, trim(Renipress) AS renipress,
       try_cast(replace(trim(EdadMeses), ',', '.') AS decimal(12,6)) AS edad_meses,
       try_cast(replace(trim(Peso), ',', '.') AS decimal(12,6)) AS peso,
       try_cast(replace(trim(Talla), ',', '.') AS decimal(12,6)) AS talla,
       upper(trim(Sexo)) AS sexo, upper(trim(Dx_TE)) AS dx_te,
       to_json(struct(Renipress, EdadMeses, Peso, Talla, Sexo, Dx_TE)) AS valores_origen,
       _corrupt_record
FROM sien.raw_pt;

CREATE OR REPLACE TEMP VIEW evaluado AS
SELECT *,
       concat_ws('|',
         CASE WHEN _corrupt_record IS NOT NULL THEN 'CSV_MALFORMADO' END,
         CASE WHEN renipress IS NULL OR renipress = '' THEN 'SIN_RENIPRESS' END,
         CASE WHEN edad_meses IS NULL OR edad_meses < 0 OR edad_meses >= 60 THEN 'EDAD_INVALIDA' END,
         CASE WHEN peso IS NULL OR peso <= 0 THEN 'PESO_INVALIDO' END,
         CASE WHEN talla IS NULL OR talla <= 0 THEN 'TALLA_INVALIDA' END,
         CASE WHEN sexo IS NULL OR sexo NOT IN ('M','F') THEN 'SEXO_INVALIDO' END,
         CASE WHEN dx_te IS NULL OR dx_te NOT IN ('NORMAL','D.CRÓNICA','D.CRONICA') THEN 'DX_INVALIDO' END
       ) AS motivo,
       pmod(xxhash64(renipress), 100) AS grupo
FROM tipado;

CREATE TABLE sien.rechazos USING PARQUET AS
SELECT archivo_origen, valores_origen, _corrupt_record, motivo
FROM evaluado WHERE motivo <> '';

CREATE TABLE sien.nutricion_pt USING PARQUET AS
SELECT archivo_origen, renipress, edad_meses, peso, talla, sexo, dx_te,
       CASE WHEN grupo < 70 THEN 'train' WHEN grupo < 85 THEN 'validation' ELSE 'test' END AS split
FROM evaluado WHERE motivo = '';

SELECT assert_true(
  (SELECT count(*) FROM sien.raw_pt) =
  (SELECT count(*) FROM sien.nutricion_pt) + (SELECT count(*) FROM sien.rechazos)
);

SELECT motivo, count(*) AS filas FROM sien.rechazos GROUP BY motivo;
