import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object ChurnAnalysis {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Telco Churn Analysis")
      .master("local[*]")
      .getOrCreate()

    import spark.implicits._

    val df = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("data/WA_Fn-UseC_-Telco-Customer-Churn.csv")

    val dfClean = df.withColumn(
      "TotalCharges",
      when($"TotalCharges" === " " || $"TotalCharges".isNull, lit(0))
        .otherwise($"TotalCharges".cast("double"))
    )

    val dfReady = dfClean.withColumn(
      "churn_flag",
      when($"Churn" === "Yes", 1).otherwise(0)
    )

    println(s"总记录数: ${dfReady.count()}")
    dfReady.select("TotalCharges", "Churn", "churn_flag").show(5)
    dfReady.groupBy("gender").count().show()

    spark.stop()
  }
}
