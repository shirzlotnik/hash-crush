package models

case class GeoFeature(id: String,
                      geoJson: String,
                      attributes: String,
                      fileId: String,
                      layerName: String)
