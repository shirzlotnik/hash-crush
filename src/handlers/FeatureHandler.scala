package handlers

import org.locationtech.jts.geom._
import org.locationtech.jts.precision.GeometryPrecisionReducer
import org.locationtech.jts.geom.PrecisionModel
import org.wololo.jts2geojson.GeoJSONReader
import io.circe._
import io.circe.parser._
import models.HashCrush
import org.json.JSONObject

import java.security.MessageDigest


object FeatureHandler {
  implicit val factory: GeometryFactory = new GeometryFactory()

  def parseGeoJsonToGeometry(geoJsonStr: String, id: String): Option[Geometry] = {
    try {
      val reader = new GeoJSONReader()
      val geom = reader.read(geoJsonStr)

      Some(geom)
    } catch {
      case e: Exception =>
        println(geoJsonStr)
        println(id)
        throw e
    }
  }

  def reduceGeometryPrecision(geometry: Geometry, id: String): Geometry = {
    try {
      val precisionModel: PrecisionModel = new PrecisionModel(10 ^ 5); // For 5 decimal places
      val reducer: GeometryPrecisionReducer = new GeometryPrecisionReducer(precisionModel)
      val reducedGeometry = reducer.reduce(geometry)

      reducedGeometry
    } catch{
      case e: Exception =>
        println(e.getCause)
        println(geometry.toText)
        throw e
    }
  }

  def calculateAttributesHash(attributes: String, id: String): Option[String] = {
    val removeFeatureId: Option[Json] = parse(attributes) match {
      case Left(error) =>
        println(error.getCause)
        println(id)
        None
      case Right(json) =>
        Some(json.mapObject(j => j.remove("featureId")))
    }

    if (removeFeatureId.isDefined) {
      val attributesMD5 =  MessageDigest.getInstance("MD5").digest(removeFeatureId.get.noSpaces.getBytes)
      val attributesHash = attributesMD5.map("%02x".format(_)).mkString
      Some(attributesHash)
    } else None
  }

  def calculateHashCrush(geoHash: Option[String], attributesHash: String, fileId: String, layerName: String): Option[HashCrush] = {
    if (geoHash.isDefined) {
      val combinedString = s"$geoHash$attributesHash$fileId$layerName"
      val featureIdMD5: Array[Byte] = MessageDigest.getInstance("MD5").digest(combinedString.getBytes)
      val featureId = featureIdMD5.map("%02x".format(_)).mkString
      val pipi = HashCrush(featureId, geoHash.get, attributesHash, geoHash.get + attributesHash)
      Some(pipi)
    } else {
      None
    }
  }
}
