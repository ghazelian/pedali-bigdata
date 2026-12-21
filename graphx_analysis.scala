import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ShortestPaths
import org.apache.spark.rdd.RDD

val t0 = System.nanoTime()

val vDF = spark.read.parquet("s3a://lake/gold/graph_analysis/result_type=vertices_num/")
val eDF = spark.read.parquet("s3a://lake/gold/graph_analysis/result_type=edges_num/")

val verticesRDD: RDD[(VertexId, (String, String, String))] = vDF.rdd.map(r =>
  (r.getAs[Long]("vertex_id"), (r.getAs[String]("id"), r.getAs[String]("city"), r.getAs[String]("zone_type")))
)

val edgesRDD: RDD[Edge[Long]] = eDF.rdd.map(r =>
  Edge(r.getAs[Long]("src_num"), r.getAs[Long]("dst_num"), r.getAs[Long]("trip_count"))
)

val graph = Graph(verticesRDD, edgesRDD).cache()

// 1. Degrees
val degRDD = graph.degrees
println("=== GRAPHX TOP DEGREES ===")
degRDD.join(verticesRDD).sortBy(_._2._1, ascending = false).take(5).foreach(println)

// 2. PageRank
val pr = graph.pageRank(0.0001).vertices
println("=== GRAPHX TOP PAGERANK ===")
pr.join(verticesRDD).sortBy(_._2._1, ascending = false).take(10).foreach(println)

// 3. Connected Components
val cc = graph.connectedComponents().vertices
println("=== GRAPHX CONNECTED COMPONENTS COUNT ===")
println(cc.map(_._2).distinct().count())

// 4. ShortestPaths toward 2 reference stations (main 'gare' stations)
val landmarks = verticesRDD.filter(_._2._3 == "gare").map(_._1).take(2).toSeq
println("Landmarks (gare VertexIds): " + landmarks.mkString(", "))
val sp = ShortestPaths.run(graph, landmarks).vertices
println("=== GRAPHX SHORTEST PATHS SAMPLE ===")
sp.join(verticesRDD).filter(_._2._1.nonEmpty).take(5).foreach(println)

val elapsed = (System.nanoTime() - t0) / 1e9
println(f"GraphX Scala execution time: $elapsed%.2f s")
System.exit(0)
