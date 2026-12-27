// Phase 6C — analyse du graphe OD reel. Depuis la racine :
// :load scripts/12_graphx_analysis.scala
// Le script quitte spark-shell avec code 1 si un controle echoue.
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths, StandardOpenOption}
import java.security.MessageDigest
import java.time.Instant
import java.time.format.DateTimeFormatter
import java.util.UUID
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.graphx._
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object GraphXRealAnalysis {
  val inputRun = "20261214T195654Z-a41f309d"
  val period = "2026-10"
  val mapper = new ObjectMapper()

  def sha256(path: Path): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    val stream = Files.newInputStream(path)
    try {
      val buffer = new Array[Byte](8192)
      var n = stream.read(buffer)
      while (n != -1) {
        digest.update(buffer, 0, n)
        n = stream.read(buffer)
      }
    } finally stream.close()
    digest.digest().map(b => f"${b & 0xff}%02x").mkString
  }

  def saveJson(path: Path, value: com.fasterxml.jackson.databind.JsonNode): Unit = {
    val bytes = mapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(value)
    Files.write(path, bytes, StandardOpenOption.CREATE_NEW)
  }

  def run(spark: SparkSession): Unit = {
    val started = System.nanoTime()
    val startedUtc = Instant.now()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")
    require(sc.version == "4.2.1" && sc.master == "local[2]", "Spark 4.2.1 local[2] requis")
    require(sc.getConf.get("spark.driver.memory") == "2g", "Driver 2g requis")
    require(scala.util.Properties.versionNumberString == "2.13.18", "Scala 2.13.18 requis")
    require(System.getProperty("java.version").startsWith("17.0.12"), "Java 17.0.12 requis")

    val root = Paths.get(System.getProperty("user.dir")).toAbsolutePath.normalize()
    val base = root.resolve("data/processed/graph").resolve(period)
    val input = base.resolve(inputRun)
    val inputManifestPath = input.resolve("run_manifest.json")
    require(Files.isRegularFile(inputManifestPath), s"Manifeste 6B absent : $inputManifestPath")
    val inputManifest = mapper.readTree(Files.readAllBytes(inputManifestPath))
    require(inputManifest.path("status").asText() == "validated", "Run 6B non valide")
    require(inputManifest.path("run_id").asText() == inputRun, "Run 6B inattendu")
    val reference = inputManifest.path("counts")

    val verticesDf = spark.read.parquet(input.resolve("vertices.parquet").toString)
    val edgesDf = spark.read.parquet(input.resolve("edges_od.parquet").toString)
    val vertexFields = Seq("id" -> LongType, "Zone" -> StringType, "Borough" -> StringType)
    val edgeFields = Seq("src" -> LongType, "dst" -> LongType,
      "trip_count" -> LongType, "is_self_loop" -> BooleanType)
    vertexFields.foreach { case (name, kind) =>
      require(verticesDf.schema.fieldNames.contains(name) && verticesDf.schema(name).dataType == kind,
        s"Type de sommet invalide : $name")
    }
    edgeFields.foreach { case (name, kind) =>
      require(edgesDf.schema.fieldNames.contains(name) && edgesDf.schema(name).dataType == kind,
        s"Type d'arete invalide : $name")
    }

    val vertexCount = verticesDf.count()
    val edgeCount = edgesDf.count()
    require(vertexCount == reference.path("vertices").asLong(), "Nombre de sommets different de 6B")
    require(edgeCount == reference.path("edges").asLong(), "Nombre d'aretes different de 6B")
    require(verticesDf.filter(col("id").isNull).count() == 0L, "ID sommet nul")
    require(verticesDf.select("id").distinct().count() == vertexCount, "IDs sommets dupliques")
    require(edgesDf.filter(col("src").isNull || col("dst").isNull ||
      col("trip_count").isNull || col("is_self_loop").isNull || col("trip_count") <= 0L).count() == 0L,
      "Arete invalide ou poids non positif")
    require(edgesDf.select("src", "dst").distinct().count() == edgeCount, "Couples OD dupliques")
    require(edgesDf.filter(col("is_self_loop") =!= (col("src") === col("dst"))).count() == 0L,
      "Drapeau de boucle incorrect")
    val ids = verticesDf.select(col("id").alias("vertex_id"))
    val missingSrc = edgesDf.join(broadcast(ids), col("src") === col("vertex_id"), "left_anti").count()
    val missingDst = edgesDf.join(broadcast(ids), col("dst") === col("vertex_id"), "left_anti").count()
    require(missingSrc == 0L && missingDst == 0L,
      s"Extremites manquantes : source=$missingSrc destination=$missingDst")

    // GraphX conserve les sommets fournis, y compris les cinq sans relation.
    val vertexRdd = verticesDf.select("id", "Zone", "Borough").rdd.map { r =>
      (r.getLong(0): VertexId, (r.getString(1), r.getString(2)))
    }.repartition(2)
    val edgeRdd = edgesDf.select("src", "dst", "trip_count").rdd.map { r =>
      Edge(r.getLong(0), r.getLong(1), r.getLong(2))
    }.repartition(2)
    val graph = Graph(vertexRdd, edgeRdd, ("UNKNOWN", "UNKNOWN")).cache()
    val topology = graph.subgraph(epred = e => e.srcId != e.dstId).cache()
    try {
      require(graph.vertices.count() == vertexCount && graph.edges.count() == edgeCount,
        "GraphX a change le nombre de sommets ou d'aretes")
      val labels = graph.vertices.collect().toMap
      require(labels.size == vertexCount && !labels.values.exists(_._1 == "UNKNOWN"),
        "GraphX a cree ou perdu un sommet")
      val totalTrips = graph.edges.map(_.attr).fold(0L)(_ + _)
      require(totalTrips == reference.path("graph_eligible_trips").asLong(),
        "Poids total different de 6B")
      val loopEdges = graph.edges.filter(e => e.srcId == e.dstId).count()
      val nonLoopEdges = topology.edges.count()
      require(loopEdges == reference.path("self_loop_edges").asLong() &&
        nonLoopEdges + loopEdges == edgeCount, "Bilan des boucles incorrect")

      // Les strengths comptent les trajets ; une boucle contribue une fois a chaque sens.
      val incoming = graph.aggregateMessages[Long](c => c.sendToDst(c.attr), _ + _).collect().toMap
      val outgoing = graph.aggregateMessages[Long](c => c.sendToSrc(c.attr), _ + _).collect().toMap
      val loops = graph.edges.filter(e => e.srcId == e.dstId)
        .map(e => (e.srcId, e.attr)).reduceByKey(_ + _).collect().toMap
      // Les degres GraphX portent sur les relations entre zones distinctes.
      val inDegree = topology.inDegrees.collect().toMap
      val outDegree = topology.outDegrees.collect().toMap
      require(incoming.values.sum == totalTrips && outgoing.values.sum == totalTrips,
        "Sommes des strengths non conservees")
      require(inDegree.values.map(_.toLong).sum == nonLoopEdges &&
        outDegree.values.map(_.toLong).sum == nonLoopEdges, "Sommes des degres incorrectes")
      require(loops.values.sum == reference.path("self_loop_trips").asLong(),
        "Volume intra-zone different de 6B")

      val component = topology.connectedComponents().vertices.collect().toMap
      val rank = topology.staticPageRank(20, 0.15).vertices.collect().toMap
      require(component.size == vertexCount && rank.size == vertexCount,
        "Composantes ou PageRank ont perdu des sommets")
      require(rank.values.forall(x => !x.isNaN && !x.isInfinity && x >= 0.0),
        "PageRank non fini ou negatif")

      val metricRows = labels.toSeq.sortBy(_._1).map { case (id, (zone, borough)) =>
        val inD = inDegree.getOrElse(id, 0)
        val outD = outDegree.getOrElse(id, 0)
        val inS = incoming.getOrElse(id, 0L)
        val outS = outgoing.getOrElse(id, 0L)
        Row(id, zone, borough, inD, outD, inS, outS, loops.getOrElse(id, 0L),
          rank(id), component(id), inS == 0L && outS == 0L)
      }
      val isolatedIds = metricRows.filter(_.getBoolean(10)).map(_.getLong(0))
      require(isolatedIds.size == reference.path("isolated_vertices").asInt(),
        "Nombre de sommets isoles different de 6B")
      require(isolatedIds.forall { id =>
        inDegree.getOrElse(id, 0) == 0 && outDegree.getOrElse(id, 0) == 0 &&
        incoming.getOrElse(id, 0L) == 0L && outgoing.getOrElse(id, 0L) == 0L
      }, "Sommet isole avec metrique non nulle")
      val componentSizes = component.toSeq.groupBy(_._2).toSeq
        .map { case (id, members) => (id, members.size) }.sortBy(x => (-x._2, x._1))
      require(componentSizes.map(_._2).sum == vertexCount, "Composantes incompletes")

      // Top 20 des corridors hors boucles, tri reproductible en cas d'ex aequo.
      val topEdges = topology.edges.map(e => (e.srcId, e.dstId, e.attr))
        .takeOrdered(20)(Ordering.by[(Long, Long, Long), (Long, Long, Long)](
          e => (-e._3, e._1, e._2))).toSeq
      val corridorRows = topEdges.zipWithIndex.map { case ((src, dst, trips), index) =>
        Row(index + 1, src, dst, labels(src)._1, labels(dst)._1,
          labels(src)._2, labels(dst)._2, trips, trips.toDouble / totalTrips.toDouble)
      }

      val metricSchema = StructType(Seq(
        StructField("id", LongType, false), StructField("Zone", StringType, false),
        StructField("Borough", StringType, false), StructField("in_degree", IntegerType, false),
        StructField("out_degree", IntegerType, false), StructField("in_strength", LongType, false),
        StructField("out_strength", LongType, false), StructField("self_loop_trips", LongType, false),
        StructField("pagerank_topology", DoubleType, false),
        StructField("component_id", LongType, false), StructField("is_isolated", BooleanType, false)))
      val corridorSchema = StructType(Seq(
        StructField("rank", IntegerType, false), StructField("src", LongType, false),
        StructField("dst", LongType, false), StructField("src_zone", StringType, false),
        StructField("dst_zone", StringType, false), StructField("src_borough", StringType, false),
        StructField("dst_borough", StringType, false), StructField("trip_count", LongType, false),
        StructField("share_graph_trips", DoubleType, false)))

      val runId = "analysis-" + DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'")
        .withZone(java.time.ZoneOffset.UTC).format(startedUtc) + "-" + UUID.randomUUID().toString.take(8)
      val output = base.resolve(runId)
      Files.createDirectory(output)
      val metricsPath = output.resolve("vertex_metrics.parquet")
      val corridorsPath = output.resolve("top_corridors.parquet")
      val metricsDf = spark.createDataFrame(sc.parallelize(metricRows, 1), metricSchema)
      val corridorsDf = spark.createDataFrame(sc.parallelize(corridorRows, 1), corridorSchema)
      metricsDf.write.mode("errorifexists").option("compression", "snappy").parquet(metricsPath.toString)
      corridorsDf.write.mode("errorifexists").option("compression", "snappy").parquet(corridorsPath.toString)

      val readMetrics = spark.read.parquet(metricsPath.toString)
      val readCorridors = spark.read.parquet(corridorsPath.toString)
      require(readMetrics.count() == vertexCount && readCorridors.count() == topEdges.size,
        "Relecture Parquet : nombres de lignes incorrects")
      require(readMetrics.schema.fieldNames.toSeq == metricSchema.fieldNames.toSeq &&
        readCorridors.schema.fieldNames.toSeq == corridorSchema.fieldNames.toSeq,
        "Relecture Parquet : schema incorrect")
      val rereadStrength = readMetrics.agg(sum("in_strength"), sum("out_strength")).first()
      require(rereadStrength.getLong(0) == totalTrips && rereadStrength.getLong(1) == totalTrips,
        "Relecture Parquet : strengths incorrects")
      require(readMetrics.select("id").distinct().count() == vertexCount,
        "Relecture Parquet : sommets perdus ou dupliques")

      val summary = mapper.createObjectNode()
      summary.put("period", period)
      summary.put("input_run_id", inputRun)
      summary.put("analysis_run_id", runId)
      summary.put("vertices", vertexCount)
      summary.put("edges", edgeCount)
      summary.put("non_loop_edges", nonLoopEdges)
      summary.put("self_loop_edges", loopEdges)
      summary.put("graph_trips", totalTrips)
      summary.put("self_loop_trips", loops.values.sum)
      summary.put("in_strength_sum", incoming.values.sum)
      summary.put("out_strength_sum", outgoing.values.sum)
      summary.put("in_degree_sum", inDegree.values.map(_.toLong).sum)
      summary.put("out_degree_sum", outDegree.values.map(_.toLong).sum)
      summary.put("weak_component_count", componentSizes.size)
      summary.put("largest_weak_component_size", componentSizes.head._2)
      summary.put("isolated_vertex_count", isolatedIds.size)
      val isolatedJson = summary.putArray("isolated_vertex_ids")
      isolatedIds.foreach(isolatedJson.add)
      val componentsJson = summary.putArray("weak_components")
      componentSizes.foreach { case (id, size) =>
        val item = componentsJson.addObject(); item.put("component_id", id); item.put("size", size)
      }
      def addRanking(name: String, score: Long => Double): Unit = {
        val array = summary.putArray(name)
        labels.keys.toSeq.sortBy(id => (-score(id), id)).take(10).zipWithIndex.foreach {
          case (id, index) =>
            val item = array.addObject()
            item.put("rank", index + 1); item.put("id", id)
            item.put("Zone", labels(id)._1); item.put("Borough", labels(id)._2)
            item.put("value", score(id))
        }
      }
      addRanking("top_in_strength", id => incoming.getOrElse(id, 0L).toDouble)
      addRanking("top_out_strength", id => outgoing.getOrElse(id, 0L).toDouble)
      addRanking("top_in_degree", id => inDegree.getOrElse(id, 0).toDouble)
      addRanking("top_out_degree", id => outDegree.getOrElse(id, 0).toDouble)
      addRanking("top_pagerank_topology", id => rank(id))
      val corridorJson = summary.putArray("top_corridors")
      topEdges.zipWithIndex.foreach { case ((src, dst, trips), index) =>
        val item = corridorJson.addObject()
        item.put("rank", index + 1); item.put("src", src); item.put("dst", dst)
        item.put("src_zone", labels(src)._1); item.put("dst_zone", labels(dst)._1)
        item.put("trip_count", trips)
      }
      saveJson(output.resolve("graph_summary.json"), summary)
      require(mapper.readTree(Files.readAllBytes(output.resolve("graph_summary.json")))
        .path("graph_trips").asLong() == totalTrips, "Relecture du resume JSON incorrecte")

      val duration = (System.nanoTime() - started).toDouble / 1e9
      val manifest = mapper.createObjectNode()
      manifest.put("status", "validated")
      manifest.put("phase", "6C")
      manifest.put("period", period)
      manifest.put("run_id", runId)
      manifest.put("input_run_id", inputRun)
      manifest.put("input_manifest_sha256", sha256(inputManifestPath))
      manifest.put("started_utc", startedUtc.toString)
      manifest.put("completed_utc", Instant.now().toString)
      manifest.put("duration_seconds", duration)
      manifest.put("spark_version", sc.version)
      manifest.put("scala_version", scala.util.Properties.versionNumberString)
      manifest.put("java_version", System.getProperty("java.version"))
      manifest.put("master", sc.master)
      manifest.put("driver_memory", sc.getConf.get("spark.driver.memory"))
      manifest.put("shuffle_partitions", spark.conf.get("spark.sql.shuffle.partitions"))
      manifest.put("pagerank_iterations", 20)
      manifest.put("pagerank_reset_probability", 0.15)
      manifest.put("pagerank_weighting", "topology_unweighted; self_loops_excluded")
      manifest.put("degree_rule", "distinct_neighbors; self_loops_excluded")
      manifest.put("strength_rule", "trip_count; self_loops_included")
      manifest.put("component_rule", "weakly_connected; self_loops_excluded")
      manifest.put("corridor_rule", "top_20_directed; self_loops_excluded")
      manifest.put("vertices", vertexCount)
      manifest.put("edges", edgeCount)
      manifest.put("graph_trips", totalTrips)
      manifest.put("non_loop_edges", nonLoopEdges)
      manifest.put("isolated_vertices", isolatedIds.size)
      manifest.put("checks", "input_schema,unique_ids,unique_od,positive_weights,endpoint_references,graph_counts,strength_conservation,degree_conservation,self_loops,isolated_vertices,finite_pagerank,parquet_reread,json_reread")
      manifest.put("vertex_metrics_path", root.relativize(metricsPath).toString.replace('\\', '/'))
      manifest.put("top_corridors_path", root.relativize(corridorsPath).toString.replace('\\', '/'))
      manifest.put("graph_summary_path", root.relativize(output.resolve("graph_summary.json")).toString.replace('\\', '/'))
      saveJson(output.resolve("analysis_manifest.json"), manifest)
      require(mapper.readTree(Files.readAllBytes(output.resolve("analysis_manifest.json")))
        .path("status").asText() == "validated", "Relecture du manifeste incorrecte")
      println(s"GRAPHX_6C_PASS run=$runId vertices=$vertexCount edges=$edgeCount trips=$totalTrips " +
        s"components=${componentSizes.size} isolated=${isolatedIds.size} duration_seconds=$duration")
      println("TOP_CORRIDORS " + topEdges.take(5).map { case (src, dst, trips) =>
        s"$src->$dst:$trips" }.mkString(","))
      println("TOP_PAGERANK " + labels.keys.toSeq.sortBy(id => (-rank(id), id)).take(5)
        .map(id => s"$id:${rank(id)}").mkString(","))
    } finally {
      topology.unpersist(blocking = false)
      graph.unpersist(blocking = false)
    }
  }
}

try {
  GraphXRealAnalysis.run(spark)
  sc.stop()
  System.exit(0)
} catch {
  case error: Throwable =>
    error.printStackTrace()
    sc.stop()
    System.exit(1)
}
