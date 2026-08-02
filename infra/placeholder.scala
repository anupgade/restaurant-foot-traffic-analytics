// AWS Glue always Scala-compiles whatever ScriptLocation points to, even
// when the real job logic is a precompiled class loaded via --extra-jars
// and selected with --class. This placeholder exists only to satisfy that
// compile step; it is never executed.
object GlueJobPlaceholder {
  def main(sysArgs: Array[String]): Unit = ()
}
