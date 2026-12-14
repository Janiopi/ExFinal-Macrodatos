package sien

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}

import org.apache.spark.ml.classification.RandomForestClassifier
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

object Modelos {
  private val seed = 531L
  private val features = Array("edad", "medida", "sexo")
  private val width = 8
  private val epsilon = 0.3
  private val lambda = 0.01
  private val epochs = 24
  private val referenceSize = 1024
  private val cache = StorageLevel.MEMORY_AND_DISK

  private case class Point(age: Double, size: Double, sex: Double, label: Double)
  private case class Scaling(mean: Array[Double], sd: Array[Double]) {
    def apply(point: Point): Array[Double] =
      Array((point.age - mean(0)) / sd(0), (point.size - mean(1)) / sd(1),
        (point.sex - mean(2)) / sd(2))
  }

  private def points(frame: DataFrame): RDD[Point] =
    frame.select("edad", "medida", "sexo", "label").rdd.map { row =>
      Point(row.getDouble(0), row.getDouble(1), row.getDouble(2), row.getDouble(3))
    }

  private def save(frame: DataFrame, folder: Path, name: String): Unit = {
    val lines = frame.toJSON.collect()
    Files.write(folder.resolve(name + ".jsonl"), (lines.mkString("\n") + "\n").getBytes(UTF_8))
  }

  private def ratio(numerator: Double, denominator: Double): Double =
    if (denominator == 0) 0.0 else numerator / denominator

  private def classification(prediction: DataFrame): DataFrame = prediction
    .selectExpr("sum(int(label=1 AND prediction=1)) AS tp", "sum(int(label=0 AND prediction=0)) AS tn",
      "sum(int(label=0 AND prediction=1)) AS fp", "sum(int(label=1 AND prediction=0)) AS fn")
    .selectExpr("*", "(tp+tn)/(tp+tn+fp+fn) AS accuracy",
      "coalesce(tp/(tp+fp),0D) AS precision", "coalesce(tp/(tp+fn),0D) AS recall",
      "coalesce(2D*tp/(2*tp+fp+fn),0D) AS f1")

  private def regression(prediction: DataFrame): DataFrame = prediction
    .selectExpr("avg(pow(prediction-label,2)) AS mse", "avg(abs(prediction-label)) AS mae",
      "var_pop(label) AS var_label").selectExpr("sqrt(mse) AS rmse", "mse", "mae",
      "1D-mse/var_label AS r2")

  private def neural(x: Array[Double], w: Array[Double], hidden: Array[Double]): Double = {
    var y = w.last
    var j = 0
    while (j < width) {
      val i = j * 5
      hidden(j) = math.tanh(w(i) * x(0) + w(i+1) * x(1) + w(i+2) * x(2) + w(i+3))
      y += hidden(j) * w(i+4)
      j += 1
    }
    y
  }

  private def linear(x: Array[Double], w: Array[Double]): Double =
    w(0)*x(0) + w(1)*x(1) + w(2)*x(2) + w(3)

  private def forecast(p: Point, scaling: Scaling, weights: Array[Double], mlp: Boolean,
                       center: Double, yScale: Double): Double = {
    val x = scaling(p)
    if (mlp) center + yScale * neural(x, weights, new Array[Double](width))
    else center + linear(x, weights)
  }

  private def gradient(data: RDD[Point], scaling: Scaling, weights: Array[Double], mlp: Boolean,
                       center: Double, yScale: Double): Array[Double] = {
    val broadcast = data.sparkContext.broadcast(weights)
    try data.mapPartitions { rows =>
      val w = broadcast.value
      val result = new Array[Double](w.length + 1)
      val hidden = new Array[Double](width)
      rows.foreach { p =>
        val x = scaling(p)
        if (mlp) {
          val error = neural(x, w, hidden) - (p.label - center)/yScale
          result(w.length) += error * error * yScale * yScale
          var j = 0
          while (j < width) {
            val i = j * 5
            val back = 2 * error * w(i+4) * (1 - hidden(j)*hidden(j))
            result(i) += back*x(0)
            result(i+1) += back*x(1)
            result(i+2) += back*x(2)
            result(i+3) += back
            result(i+4) += 2*error*hidden(j)
            j += 1
          }
          result(w.length-1) += 2*error
        } else {
          val error = linear(x, w) - (p.label - center)
          result(w.length) += math.max(0, math.abs(error) - epsilon)
          if (math.abs(error) > epsilon) {
            val sign = math.signum(error)
            result(0) += sign*x(0)
            result(1) += sign*x(1)
            result(2) += sign*x(2)
            result(3) += sign
          }
        }
      }
      Iterator.single(result)
    }.reduce { (a, b) => a.indices.foreach(i => a(i) += b(i)); a }
    finally broadcast.destroy()
  }

  private def regress(train: DataFrame, validation: DataFrame, test: DataFrame, scaling: Scaling,
                      stats: Array[Double], count: Long, mlp: Boolean):
      (DataFrame, Seq[(Int, Double, Double)], Int) = {
    val spark = train.sparkSession
    import spark.implicits._
    val trainPoints = points(train).persist(cache)
    val validPoints = points(validation).persist(cache)
    val center = stats(6)
    val yScale = if (stats(7) > 0) stats(7) else 1.0
    val random = new scala.util.Random(seed)
    var w = if (mlp) Array.fill(width*5+1)(random.nextGaussian()*0.18) else Array.fill(4)(0.0)
    var grad = gradient(trainPoints, scaling, w, mlp, center, yScale)
    var selected = w
    var best = Double.PositiveInfinity
    var selectedEpoch = 0
    val curve = (1 to epochs).map { epoch =>
      val step = if (mlp) 0.12 else 1.2 / math.sqrt(epoch.toDouble)
      w = w.indices.map { i =>
        val reg = if (!mlp && i < 3) lambda*w(i) else 0.0
        w(i) - step*(grad(i)/count + reg)
      }.toArray
      grad = gradient(trainPoints, scaling, w, mlp, center, yScale)
      val penalty = if (mlp) 0.0 else lambda/2*w.take(3).map(x => x*x).sum
      val snapshot = w
      val validMse = validPoints.map { p =>
        val e = forecast(p, scaling, snapshot, mlp, center, yScale) - p.label
        e * e
      }.mean()
      if (validMse < best) {
        best = validMse
        selected = w
        selectedEpoch = epoch
      }
      (epoch, grad.last/count + penalty, validMse)
    }
    trainPoints.unpersist()
    validPoints.unpersist()
    val frozen = selected
    val predictions = points(test).map { p =>
      (p.age, p.size, p.sex, p.label, forecast(p, scaling, frozen, mlp, center, yScale))
    }.toDF("edad", "medida", "sexo", "label", "prediction")
    (predictions, curve, selectedEpoch)
  }

  private def forest(train: DataFrame, valid: DataFrame, test: DataFrame):
      (DataFrame, Seq[(Int, Double, Double)], Int) = {
    val assembler = new VectorAssembler().setInputCols(features).setOutputCol("features")
    val training = assembler.transform(train)
    val validation = assembler.transform(valid)
    val candidates = Seq(4, 8, 12, 20).map { trees =>
      val model = new RandomForestClassifier().setSeed(seed).setNumTrees(trees).setMaxDepth(5)
        .setMaxMemoryInMB(64).fit(training)
      def error(df: DataFrame): Double = model.transform(df)
        .selectExpr("avg(double(label <> prediction))").head().getDouble(0)
      (trees, error(training), error(validation), model)
    }
    val best = candidates.minBy(c => (c._3, c._1))
    (best._4.transform(assembler.transform(test)).select("edad", "medida", "sexo", "label", "prediction"),
      candidates.map(c => (c._1, c._2, c._3)), best._1)
  }

  private def knnLabels(x: Array[Double], reference: Array[(Array[Double], Double)],
                        ks: Seq[Int], distances: Array[Double], labels: Array[Double]): Seq[Double] = {
    java.util.Arrays.fill(distances, Double.PositiveInfinity)
    var r = 0
    while (r < reference.length) {
      val (ref, label) = reference(r)
      val a = x(0)-ref(0)
      val b = x(1)-ref(1)
      val c = x(2)-ref(2)
      val distance = a*a+b*b+c*c
      var i = distances.length - 1
      if (distance < distances(i)) {
        while (i > 0 && distance < distances(i-1)) {
          distances(i) = distances(i-1)
          labels(i) = labels(i-1)
          i -= 1
        }
        distances(i) = distance
        labels(i) = label
      }
      r += 1
    }
    ks.map(k => if (labels.iterator.take(k).sum * 2 > k) 1.0 else 0.0)
  }

  private def knn(train: DataFrame, valid: DataFrame, test: DataFrame, scaling: Scaling):
      (DataFrame, Seq[(Int, Double, Double)], Int) = {
    val spark = train.sparkSession
    import spark.implicits._
    val reference = points(train.orderBy(xxhash64(col("renipress"), col("edad"), col("medida"),
      col("sexo"), col("label"), lit(seed)), col("renipress"), col("edad"), col("medida"),
      col("sexo"), col("label")).limit(referenceSize)).collect().map(p => (scaling(p), p.label))
    val candidates = Seq(1, 3, 5, 9, 15).filter(_ <= reference.length)
    val broadcast = spark.sparkContext.broadcast(reference)
    def predict(frame: DataFrame, ks: Seq[Int]) = points(frame).mapPartitions { rows =>
      val distances = new Array[Double](ks.max)
      val labels = new Array[Double](ks.max)
      rows.map(p => (p, knnLabels(scaling(p), broadcast.value, ks, distances, labels)))
    }
    val errors = predict(valid, candidates).map { case (p, labels) =>
      labels.map(y => if (y == p.label) 0.0 else 1.0).toArray
    }.reduce { (a, b) => a.indices.foreach(i => a(i) += b(i)); a }
    val size = valid.count()
    val curve = candidates.zip(errors).map { case (k, errors) => (k, Double.NaN, errors/size) }
    val k = curve.minBy(c => (c._3, c._1))._1
    val predictions = predict(test, Seq(k)).map { case (p, labels) =>
      (p.age, p.size, p.sex, p.label, labels.head)
    }.toDF("edad", "medida", "sexo", "label", "prediction")
    (predictions, curve, k)
  }

  def main(args: Array[String]): Unit = {
    val Array(model, output, profile, lot, predictionRoot) = args
    require(Set("Q1", "Q2", "Q3", "Q4")(model))
    val spark = SparkSession.builder.appName(s"SIEN $model $profile").enableHiveSupport.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._
    val folder = Paths.get(output)
    Files.createDirectories(folder.getParent)
    Files.createDirectory(folder)
    val isRegression = model == "Q1" || model == "Q2"
    val view = if (isRegression) "ml_regresion" else "ml_clasificacion"
    val middle = if (isRegression) "talla" else "peso"
    def seconds(start: Long): Double = (System.nanoTime() - start)/1e9

    try {
      val start = System.nanoTime()
      val data = spark.sql(s"""SELECT renipress, split, double(edad_meses) AS edad,
        double($middle) AS medida, double(sexo_num) AS sexo, double(label) AS label FROM sien.$view""")
        .repartition(8, col("renipress"), col("edad"), col("medida"), col("sexo"), col("label"))
        .sortWithinPartitions("renipress", "edad", "medida", "sexo", "label").persist(cache)
      val counts = data.groupBy("split").count().as[(String, Long)].collect().toMap
      require(Seq("train", "validation", "test").forall(counts.getOrElse(_, 0L) > 0))
      val train = data.where($"split" === "train")
      val valid = data.where($"split" === "validation")
      val test = data.where($"split" === "test")
      val stats = train.selectExpr("avg(edad)", "stddev_pop(edad)", "avg(medida)", "stddev_pop(medida)",
        "avg(sexo)", "stddev_pop(sexo)", "avg(label)", "stddev_pop(label)").head().toSeq.map {
          case value: Double => value
          case _ => 0.0
        }.toArray
      val scaling = Scaling(Array(stats(0), stats(2), stats(4)),
        Array(stats(1), stats(3), stats(5)).map(d => if (d > 0) d else 1.0))
      val preparation = seconds(start)
      val fitStart = System.nanoTime()
      val (lazyPrediction, curve, selected) = model match {
        case "Q3" => forest(train, valid, test)
        case "Q4" => knn(train, valid, test, scaling)
        case _ => regress(train, valid, test, scaling, stats, counts("train"), model == "Q1")
      }
      val fitting = seconds(fitStart)
      val evaluateStart = System.nanoTime()
      val prediction = lazyPrediction.persist(cache)
      val metric = if (isRegression) regression _ else classification _
      val baseline = if (isRegression) stats(6) else if (stats(6) > 0.5) 1.0 else 0.0
      val scores = metric(prediction).toJSON.head()
      val baseScores = metric(test.withColumn("prediction", lit(baseline))).toJSON.head()
      val evaluation = seconds(evaluateStart)
      val total = seconds(start)
      Files.write(folder.resolve("metricas.jsonl"), s"$scores\n".getBytes(UTF_8))
      Files.write(folder.resolve("referencia.jsonl"), s"$baseScores\n".getBytes(UTF_8))
      val curveDF = curve.toDF("paso", "entrenamiento", "validacion")
      save(curveDF.withColumn("entrenamiento",
        when(!isnan($"entrenamiento"), $"entrenamiento")), folder, "curva")
      save(Seq((model, profile, lot, spark.sparkContext.applicationId, spark.version, view,
        counts("train"), counts("validation"), counts("test"), selected, baseline, seed, 8,
        preparation, fitting, evaluation, total)).toDF("consulta", "perfil", "lote", "app_id", "spark",
        "vista", "train", "validation", "test", "seleccion", "referencia", "semilla", "particiones",
        "preparacion_s", "ajuste_s", "evaluacion_s", "total_s"), folder, "ejecucion")
      val sampleColumns = Seq("edad", "medida", "sexo", "label")
      save(test.select(sampleColumns.map(col): _*).orderBy(sampleColumns.map(col): _*).limit(20),
        folder, "entradas")
      save(prediction.orderBy("edad", "medida", "sexo", "label", "prediction").limit(20), folder, "predicciones_muestra")
      prediction.write.option("compression", "gzip").json(predictionRoot)
      prediction.unpersist()
      data.unpersist()
    } finally spark.stop()
  }
}
