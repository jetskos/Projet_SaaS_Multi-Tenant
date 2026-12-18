import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._

val vDf = spark.read.parquet("s3a://lake/silver/graph_vertices/").cache()
val eDf = spark.read.parquet("s3a://lake/silver/graph_edges/").cache()
val tenants = vDf.select("tenant_id").distinct().collect().map(_.getString(0)).sorted

for (t <- tenants) {
  val t0 = System.nanoTime()
  val tv = vDf.filter(col("tenant_id") === t).select("id", "type", "name")
  val te = eDf.filter(col("tenant_id") === t).select("src", "dst", "relation")

  val idMap = tv.rdd.map(r => (r.getString(0), r.getString(1), r.getString(2))).zipWithUniqueId().cache()
  val vertices: RDD[(VertexId, (String, String, String))] = idMap.map { case (info, vid) => (vid, info) }
  val bcLookup = sc.broadcast(idMap.map { case ((id, _, _), vid) => (id, vid) }.collectAsMap())

  val edges: RDD[Edge[String]] = te.rdd.flatMap { r =>
    for { s <- bcLookup.value.get(r.getString(0)); d <- bcLookup.value.get(r.getString(1)) }
    yield Edge(s, d, r.getString(2))
  }

  val g = Graph(vertices, edges).cache()
  val numCC = g.connectedComponents().vertices.map(_._2).distinct().count()
  val topDeg = g.degrees.join(vertices).sortBy({ case (_, (deg, (id, _, _))) => (-deg, id) }).take(5)
  val topPR  = g.staticPageRank(10).vertices.join(vertices).sortBy({ case (_, (pr, _)) => -pr }).take(3)
  val sec = (System.nanoTime() - t0) / 1e9

  println(f"\n=== GRAPHX (SCALA) TENANT $t | V=${g.numVertices} E=${g.numEdges} | CC=$numCC | Time=$sec%.2fs ===")
  println("Top 5 Degrees (compare with GraphFrames):")
  topDeg.foreach { case (_, (deg, (id, vtype, name))) => println(f"  $id%-10s ($vtype%-8s / $name%-11s) | degree = $deg") }
  println("Top 3 PageRank:")
  topPR.foreach  { case (_, (pr,  (id, vtype, name))) => println(f"  $id%-10s ($vtype%-8s / $name%-11s) | pagerank = $pr%.4f") }
}
System.exit(0)
