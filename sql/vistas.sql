CREATE OR REPLACE VIEW sien.ml_regresion AS
SELECT renipress, split, edad_meses, talla, IF(sexo = 'M', 1.0D, 0.0D) AS sexo_num, peso AS label
FROM sien.nutricion_pt;

CREATE OR REPLACE VIEW sien.ml_clasificacion AS
SELECT renipress, split, edad_meses, peso, IF(sexo = 'M', 1.0D, 0.0D) AS sexo_num,
       IF(dx_te = 'NORMAL', 0.0D, 1.0D) AS label
FROM sien.nutricion_pt;

SELECT assert_true(count(*) = 0)
FROM (SELECT renipress FROM sien.nutricion_pt GROUP BY renipress HAVING count(DISTINCT split) > 1) fuga;

SELECT split, label, count(*) AS filas, count(DISTINCT renipress) AS establecimientos
FROM sien.ml_clasificacion GROUP BY split, label ORDER BY split, label;
