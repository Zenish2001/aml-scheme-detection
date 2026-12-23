package org.apache.spark.ml.tree

/** How many training rows reached a tree node. Spark keeps it in each node's impurity statistics, which it only
  * lets code in its own `ml` package read, so this one line lives there (used by aml.batch.ModelExport). */
object NodeCover {
  def of(node: Node): Double = node.impurityStats.count
}
