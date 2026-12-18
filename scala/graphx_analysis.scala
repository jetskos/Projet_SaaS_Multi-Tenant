import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._

val orders = spark.read.parquet("s3a://lake/silver/orders_history/").filter(col("status") === "DELIVERED")
val edgeDf = orders.groupBy("courier_id", "restaurant_id").count()

val nodes = edgeDf.select(col("courier_id").alias("node"))
  .union(edgeDf.select(col("restaurant_id").alias("node")))
  .distinct().rdd.map(_.getString(0)).zipWithUniqueId().cache()

val vertices: RDD[(VertexId, String)] = nodes.map { case (name, id) => (id, name) }
val bcMap = sc.broadcast(nodes.collectAsMap())
val edges: RDD[Edge[Long]] = edgeDf.rdd.map(r => Edge(bcMap.value(r.getString(0)), bcMap.value(r.getString(1)), r.getLong(2)))

val graph = Graph(vertices, edges)
println(s"\n=== GRAPHX (SCALA) SUMMARY ===")
println(s"Vertices: ${graph.numVertices} | Edges: ${graph.numEdges}")

val numComponents = graph.connectedComponents().vertices.map(_._2).distinct().count()
println(s"Connected Components: $numComponents (6 Moroccan city delivery networks)")

val top10 = graph.staticPageRank(10).vertices
  .join(vertices)
  .filter { case (_, (_, name)) => name.startsWith("R-") }
  .sortBy({ case (_, (rank, _)) => rank }, ascending = false)
  .take(10)

println("\n=== GRAPHX (SCALA) TOP 10 RESTAURANTS BY PAGERANK ===")
top10.zipWithIndex.foreach { case ((_, (rank, name)), i) => println(f"${i + 1}%2d. $name%-6s | PageRank = $rank%.4f") }

System.exit(0)
