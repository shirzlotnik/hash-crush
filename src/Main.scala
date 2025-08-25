import handlers.FeatureHandler._
import models.GeoFeature
import org.apache.sedona.spark.SedonaContext
import org.apache.spark.sql.functions.{col, lit, udf, when}
import org.apache.spark.sql.sedona_sql.expressions.st_functions.{ST_GeoHash, ST_ReducePrecision}

object Main {


  def main(args: Array[String]): Unit = {
    val seasonedContext = SedonaContext.builder().master("local[*]").getOrCreate()
    val spark = SedonaContext.create(seasonedContext)

    import spark.implicits._

    val getParsedGeometry = udf(parseGeoJsonToGeometry _)
    val getReducedPrecision = udf(reduceGeometryPrecision _)
    val getAttributesHash = udf(calculateAttributesHash _)
    val getHashCrush = udf(calculateHashCrush _)

    val geoFeatures = Seq(
      GeoFeature("feature1",
        "{\"type\":\"Polygon\",\"coordinates\":[[[34.85673373456771,32.01274595886247],[34.86870764809552,31.993298525001236]," +
          "[34.87867536219963,31.996003142922234],[34.8722303251351,31.985184976608792],[34.905579440197045,31.9904246663135]," +
          "[34.89721222743319,32.00191655207327],[34.90398799450264,32.01830873517454],[34.89960396058879,32.02152095679824]," +
          "[34.85673373456771,32.01274595886247]]]}",
        "{\"att1\":\"val_att_1\",\"att2\":\"val_att_2\",\"featureId\":\"jsjkfajsn\"}", "file1", "layer1"),
      GeoFeature("feature2",
        "{\"type\":\"Polygon\",\"coordinates\":[[[34.85673373456755,32.01274595886248],[34.86870764809552,31.993298525001236]," +
          "[34.87867536219963,31.996003142922234],[34.8922303251367,31.985184976608798],[34.905579440197045,31.9904246663135]," +
          "[34.89721222743319,32.00191655207327],[34.90398799450264,32.01830873517454],[34.89960396058879,32.02152095679824]," +
          "[34.85673373456755,32.01274595886248]]]}",
        "{\"att1\":\"val_att_1\",\"att2\":\"val_att_2\",\"featureId\":\"dsada\"}", "file1", "layer1"),
      GeoFeature("feature3",
        "{\"type\":\"Polygon\",\"coordinates\":[[[34.85673373456755,32.01274595886248],[34.86870764809552,31.993298525001236]," +
          "[34.87867536219963,31.996003142922234],[34.8922303251367,31.985184976608798],[34.905579440197045,31.9904246663135]," +
          "[34.89721222743319,32.00191655207327],[34.90398799450264,32.01830873517454],[34.89960396058879,32.02152095679824]," +
          "[34.85673373456755,32.01274595886248]]]}",
        "{\"att1\":\"val_att_1\",\"att2\":\"val_att_2\",\"featureId\":\"dsada\"}", "file1", "layer2"),
      GeoFeature("feature4",
        "{\"type\":\"Polygon\",\"coordinates\":[[[34.85673373456755,32.01274595886248],[34.86870764809552,31.993298525001236]," +
          "[34.87867536219963,31.996003142922234],[34.8922303251367,31.985184976608798],[34.905579440197045,31.9904246663135]," +
          "[34.89721222743319,32.00191655207327],[34.90398799450264,32.01830873517454],[34.89960396058879,32.02152095679824]," +
          "[34.85673373456755,32.01274595886248]]]}",
        "{\"att1\":\"val_att_1\",\"att2\":\"abvbvb\",\"featureId\":\"dsada\"}", "file1", "layer2"),
      GeoFeature("feature6",
        "{\"type\":\"Polygon\",\"coordinates\":[[[34.866465039401476,32.01260198296778]," +
          "[34.866465039401476,31.992128024596838],[34.9035477289022,31.992128024596838]," +
          "[34.9035477289022,32.01260198296778],[34.866465039401476,32.01260198296778]]]}",
        "{\"att1\":\"val_att_1\",\"att2\":\"val_att_2\",\"featureId\":\"dsada\"}", "file1", "layer1")
    ).toDF()

    val hashCrushDf = geoFeatures.withColumn("geometry", getParsedGeometry(col("geoJson"), col("id")))
      .withColumn("attributesHash", getAttributesHash(col("attributes"), col("id")))

      .withColumn("reducePrecision", when(col("geometry").isNotNull, ST_ReducePrecision(col("geometry"), lit(13))))
      .withColumn("geoHash", ST_GeoHash(col("reducePrecision"), lit(20)))
      .withColumn("hashCrush", getHashCrush(col("geoHash"), col("attributesHash"),
        col("fileId"), col("layerName")))

    hashCrushDf.select(col("id"), col("fileId"), col("layerName"), col("attributesHash"), col("geoHash"), col("hashCrush"))
      .show(false)


  }
}