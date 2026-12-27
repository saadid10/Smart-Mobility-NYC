// Phase 6A : test GraphX synthetique uniquement, aucune lecture de donnees.
// Execution depuis spark-shell avec :load scripts/11_graphx_synthetic_check.scala
import org.apache.spark.graphx._

object GraphXSyntheticCheck {
  def run(sc: org.apache.spark.SparkContext): Unit = {
    sc.setLogLevel("WARN")
    require(sc.master == "local[2]", "Le test exige local[2]")
    require(sc.getConf.get("spark.driver.memory") == "2g", "Le driver doit avoir 2g")
    println(s"ENV Spark=${sc.version} Scala=${scala.util.Properties.versionNumberString} Java=${System.getProperty("java.version")}")
    println(s"CONFIG master=${sc.master} driver=${sc.getConf.get("spark.driver.memory")} maxHeapBytes=${Runtime.getRuntime.maxMemory()}")

    // Le sommet 4 est isole ; le sommet 2 possede une boucle de poids 3.
    val vertices = sc.parallelize(Seq((1L, "A"), (2L, "B"), (3L, "C"), (4L, "Isole")), 2)
    val edges = sc.parallelize(Seq(
      Edge(1L, 2L, 10L), Edge(1L, 3L, 5L), Edge(2L, 3L, 7L),
      Edge(3L, 1L, 4L), Edge(2L, 2L, 3L)
    ), 2)
    val graph = Graph(vertices, edges, "INCONNU")
    val topology = graph.subgraph(epred = e => e.srcId != e.dstId)

    // Les degres comptent les relations sans boucle, pas les courses.
    val inDegree = topology.inDegrees.collect().toMap
    val outDegree = topology.outDegrees.collect().toMap
    // Envoyer au destinataire = volume entrant ; a la source = sortant.
    // La boucle est incluse une fois dans chacun des deux volumes.
    val incoming = graph.aggregateMessages[Long](ctx => ctx.sendToDst(ctx.attr), (a, b) => a + b).collect().toMap
    val outgoing = graph.aggregateMessages[Long](ctx => ctx.sendToSrc(ctx.attr), (a, b) => a + b).collect().toMap
    val selfLoops = graph.edges.filter(e => e.srcId == e.dstId).map(e => (e.srcId, e.attr)).reduceByKey(_ + _).collect().toMap

    // Collect est volontairement borne a quatre sommets et cinq aretes.
    val actual = graph.vertices.collect().sortBy(_._1).map { case (id, name) =>
      (id, inDegree.getOrElse(id, 0), outDegree.getOrElse(id, 0),
        incoming.getOrElse(id, 0L), outgoing.getOrElse(id, 0L), selfLoops.getOrElse(id, 0L))
    }.toSeq
    println("id,in_degree_no_loops,out_degree_no_loops,in_volume,out_volume,self_loop_volume")
    actual.foreach(row => println(row.productIterator.mkString(",")))
    graph.edges.collect().sortBy(e => (e.srcId, e.dstId)).foreach(e => println(s"EDGE ${e.srcId}->${e.dstId} weight=${e.attr}"))

    // Valeurs attendues calculees a la main, independantes des agregations.
    val expected = Seq(
      (1L, 1, 2, 4L, 15L, 0L), (2L, 1, 1, 13L, 10L, 3L),
      (3L, 2, 1, 12L, 4L, 0L), (4L, 0, 0, 0L, 0L, 0L)
    )
    require(actual == expected, s"Resultats incorrects : $actual")
    require(graph.vertices.count() == 4L, "Sommet isole perdu")
    require(graph.edges.count() == 5L && topology.edges.count() == 4L)
    val weight = graph.edges.map(_.attr).fold(0L)(_ + _)
    require(weight == 29L && incoming.values.sum == weight && outgoing.values.sum == weight)
    require(inDegree.values.sum == 4 && outDegree.values.sum == 4)
    val directions = graph.triplets.map(t => (t.srcAttr, t.dstAttr, t.attr)).collect().toSet
    require(directions == Set(("A", "B", 10L), ("A", "C", 5L), ("B", "C", 7L), ("C", "A", 4L), ("B", "B", 3L)))
    println(s"TOTAL weight=$weight incoming=${incoming.values.sum} outgoing=${outgoing.values.sum}")
    println("GRAPHX_SYNTHETIC_PASS")
  }
}

// Un echec doit donner un code retour non nul, meme dans le REPL.
try {
  GraphXSyntheticCheck.run(sc)
  sc.stop()
  System.exit(0)
} catch {
  case error: Throwable =>
    error.printStackTrace()
    sc.stop()
    System.exit(1)
}
