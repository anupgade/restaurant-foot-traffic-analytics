name := "rag-restaurant-glue-jobs"
version := "1.0"
scalaVersion := "2.12.15" // matches Glue 4.0 runtime (Spark 3.3 / Scala 2.12)

// Glue's own classes (GlueContext, DynamicFrame, Job, GlueArgParser, ...) and
// Spark itself aren't published to Maven Central. They're supplied at compile
// time by mounting this project inside AWS's official
// public.ecr.aws/glue/aws-glue-libs Docker image (see glue_jobs/README.md) and
// picked up here as unmanaged jars. At *runtime* in actual AWS Glue, the
// service injects these same libraries automatically - only the classes in
// this project need to ship in the assembled jar.
Compile / unmanagedJars ++= {
  val sparkHome = sys.env.getOrElse("SPARK_HOME", "/home/glue_user/spark")
  val glueHome = sys.env.getOrElse("GLUE_HOME", "/home/glue_user/aws-glue-libs")
  ((file(sparkHome) / "jars") ** "*.jar").classpath ++
    ((file(glueHome) / "jars") ** "*.jar").classpath
}

assembly / assemblyMergeStrategy := {
  case PathList("META-INF", _*) => MergeStrategy.discard
  case _                        => MergeStrategy.first
}

assembly / assemblyJarName := "rag-restaurant-glue-jobs.jar"
