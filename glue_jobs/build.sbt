name := "rag-restaurant-glue-jobs"
version := "1.0"
scalaVersion := "2.12.15" // matches Glue 4.0 runtime (Spark 3.3 / Scala 2.12)

// Glue's own classes (GlueContext, DynamicFrame, Job, GlueArgParser, ...),
// plus the exact Spark/Hadoop versions Glue 4.0 runs on, ship as a single
// dependency from AWS's own public artifact repo (not Maven Central).
// It's "provided" because the AWS Glue service already puts these on the
// classpath at run time - the assembled jar only needs to contain this
// project's own two classes.
resolvers += "aws-glue-etl-artifacts" at "https://aws-glue-etl-artifacts.s3.amazonaws.com/release/"

libraryDependencies += "com.amazonaws" % "AWSGlueETL" % "4.0.0" % "provided"

assembly / assemblyMergeStrategy := {
  case PathList("META-INF", _*) => MergeStrategy.discard
  case _                        => MergeStrategy.first
}

assembly / assemblyJarName := "rag-restaurant-glue-jobs.jar"
