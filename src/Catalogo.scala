package sien

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object Catalogo {
  private val names = """Diresa,Red,Microred,EESS,Dpto_EESS,Prov_EESS,Dist_EESS,Renipress,Pais,Sexo,UbigeoPN,DepartamentoPN,ProvinciaPN,DistritoPN,CentroPobladoPN,Juntos,SIS,Pin,Qaliwarma,FechaHemoglobina,Cred,Suplementacion,Consejeria,Sesion,Ubigeo_EESS,Peso,Talla,Hemoglobina,FechaAtencion,FechaNacimiento,UbigeoREN,DepartamentoREN,ProvinciaREN,DistritoREN,AlturaREN,EdadMeses,PTZ,ZTE,ZPE,Dx_TE,Dx_PT,Dx_PE"""
  private def sqlFile(spark: SparkSession, file: String, raw: String = ""): Unit =
    new String(Files.readAllBytes(Paths.get(file)), UTF_8)
      .replace("${RAW}", raw).split(";").map(_.trim).filter(_.nonEmpty).foreach { statement =>
        println(statement)
        spark.sql(statement).show(100, truncate = false)
      }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName(s"SIEN catálogo ${args.head}").enableHiveSupport.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try args.head match {
      case "parquet" =>
        val schema = StructType((names.split(",") :+ "_corrupt_record").map(StructField(_, StringType)))
        val raw = spark.read.schema(schema).option("header", "true")
          .option("enforceSchema", "false").option("multiLine", "true")
          .option("columnNameOfCorruptRecord", "_corrupt_record").csv(args(1))
          .withColumn("archivo_origen", substring_index(input_file_name(), "/", -1))
        raw.write.parquet(args(2))
        spark.read.parquet(args(2)).groupBy("archivo_origen").count().orderBy("archivo_origen")
          .show(100, truncate = false)
      case "elt" =>
        sqlFile(spark, args(1), args(3))
        sqlFile(spark, args(2))
      case "registrar" =>
        spark.sql("CREATE DATABASE IF NOT EXISTS sien")
        val path = args(2).replace("'", "''")
        spark.sql(s"CREATE TABLE IF NOT EXISTS sien.nutricion_pt USING PARQUET LOCATION '$path'")
        require(spark.table("sien.nutricion_pt").inputFiles.forall(_.startsWith(path.stripSuffix("/") + "/")),
          "La tabla registrada apunta a otro lote")
        sqlFile(spark, args(1))
      case "verificar" | "demo" =>
        spark.sql("SHOW TABLES IN sien").show(truncate = false)
        spark.sql("DESCRIBE EXTENDED sien.nutricion_pt").show(100, truncate = false)
        spark.sql("""SELECT split, label, count(*) AS filas, count(DISTINCT renipress) AS sedes,
          sum(xxhash64(renipress, edad_meses, peso, sexo_num, label)) AS huella
          FROM sien.ml_clasificacion GROUP BY split, label ORDER BY split, label""").show(truncate = false)
        spark.sql("""SELECT split, count(*) AS filas,
          sum(xxhash64(renipress, edad_meses, talla, sexo_num, label)) AS huella
          FROM sien.ml_regresion GROUP BY split ORDER BY split""").show(truncate = false)
        spark.sql("""SELECT assert_true(count(*) = 0)
          FROM (SELECT renipress FROM sien.nutricion_pt GROUP BY renipress HAVING count(DISTINCT split) > 1)""").collect()
    } finally spark.stop()
  }
}
