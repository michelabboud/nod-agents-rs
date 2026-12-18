//! `geo`: places, routes and areas as GeoJSON (.geojson), GPX (.gpx) or KML
//! (.kml). GeoJSON goes through the `geojson` crate; GPX 1.1 and KML 2.2 are
//! written here with the escaping XML writer, because the `gpx` crate is
//! stale and `kml` adds little (dependency-pins report).
//!
//! Coordinates are always **longitude first, then latitude** (GeoJSON order,
//! also KML's), whatever the output format.

use schemars::JsonSchema;
use serde::Deserialize;

use super::rfc3339::Timestamp;
use super::xml_util::XmlWriter;
use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};

/// Most features in one file.
pub const MAX_FEATURES: usize = 10_000;
/// Most positions (coordinate pairs) across the whole file.
pub const MAX_POSITIONS: usize = 1_000_000;
/// Most rings (outer boundary plus holes) in one polygon.
pub const MAX_RINGS: usize = 1_000;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// Name of the whole collection (GPX metadata name, KML document name,
    /// a top-level `name` member in GeoJSON).
    #[serde(default)]
    pub name: Option<String>,
    /// Description of the whole collection, plain text.
    #[serde(default)]
    pub description: Option<String>,
    /// The places, routes and areas, 1 to 10000.
    pub features: Vec<Feature>,
    /// GPX only: write lines as "track" (`<trk>`, a recorded path; default)
    /// or "route" (`<rte>`, planned turn points). Ignored by GeoJSON and KML.
    #[serde(default)]
    pub gpx_lines: GpxLines,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum GpxLines {
    #[default]
    Track,
    Route,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum GeometryType {
    /// One place.
    Point,
    /// A path through two or more positions.
    Line,
    /// An area (not available in GPX).
    Polygon,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Feature {
    /// "point", "line" or "polygon".
    #[serde(rename = "type")]
    pub kind: GeometryType,
    /// Label shown on the map, plain text.
    #[serde(default)]
    pub name: Option<String>,
    /// Longer note, plain text (never interpreted as HTML).
    #[serde(default)]
    pub description: Option<String>,
    /// Positions in LONGITUDE, LATITUDE order (like GeoJSON), in decimal
    /// degrees: longitude -180..180, latitude -90..90, optional third value =
    /// elevation in metres. A point is one position `[2.2945, 48.8584]`; a
    /// line is a list of 2+ positions `[[lon, lat], [lon, lat]]`; a polygon is
    /// a list of rings `[[[lon, lat], ...]]` (first ring = outline, others =
    /// holes; a single ring may also be given as a plain list of positions).
    /// Rings are closed automatically.
    pub coordinates: Coordinates,
    /// Points only: elevation in metres, when the position has no third value.
    #[serde(default)]
    pub elevation: Option<f64>,
    /// Points only: when the point was visited, RFC 3339
    /// (`2026-12-18T09:30:00Z`).
    #[serde(default)]
    pub time: Option<String>,
    /// Lines only: one RFC 3339 time per position (GPX track point times).
    #[serde(default)]
    pub times: Option<Vec<String>>,
}

/// A position, a list of positions, or a list of rings.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum Coordinates {
    Position(Vec<f64>),
    Positions(Vec<Vec<f64>>),
    Rings(Vec<Vec<Vec<f64>>>),
}

pub struct Geo;

impl Kind for Geo {
    const NAME: &'static str = "geo";
    const SUMMARY: &'static str = "Map data — points, lines (routes/tracks) and polygons in lon/lat — as GeoJSON (.geojson), GPX (.gpx) or KML (.kml).";
    const EXTENSIONS: &'static [&'static str] = &["geojson", "gpx", "kml"];
    type Spec = Spec;

    fn make(spec: Spec, ctx: &Ctx<'_>) -> Result<Produced> {
        let text = render(spec, ctx.extension)?;
        Ok(Produced::Bytes(text.into_bytes()))
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Pos {
    lon: f64,
    lat: f64,
    ele: Option<f64>,
}

#[derive(Debug)]
enum Geom {
    Point(Pos),
    Line(Vec<Pos>),
    Polygon(Vec<Vec<Pos>>),
}

#[derive(Debug)]
struct Item {
    name: Option<String>,
    description: Option<String>,
    geom: Geom,
    time: Option<Timestamp>,
    times: Vec<Timestamp>,
}

fn render(spec: Spec, extension: &str) -> Result<String> {
    let items = validate(&spec)?;
    match extension {
        "gpx" => gpx(&spec, &items),
        "kml" => Ok(kml(&spec, &items)),
        _ => geojson(&spec, &items),
    }
}

fn position(raw: &[f64], at: &str) -> Result<Pos> {
    let (lon, lat, ele) = match raw {
        [lon, lat] => (*lon, *lat, None),
        [lon, lat, ele] => (*lon, *lat, Some(*ele)),
        _ => {
            return Err(ArtifactError::spec(
                at,
                "a position is [longitude, latitude] or [longitude, latitude, elevation]",
            ));
        }
    };
    if !lon.is_finite() || !(-180.0..=180.0).contains(&lon) {
        return Err(ArtifactError::spec(
            at,
            format!("longitude {lon} is outside -180..180 (positions are [longitude, latitude])"),
        ));
    }
    if !lat.is_finite() || !(-90.0..=90.0).contains(&lat) {
        return Err(ArtifactError::spec(
            at,
            format!("latitude {lat} is outside -90..90 (positions are [longitude, latitude])"),
        ));
    }
    if ele.is_some_and(|e| !e.is_finite()) {
        return Err(ArtifactError::spec(at, "elevation must be a finite number"));
    }
    Ok(Pos { lon, lat, ele })
}

fn positions(raw: &[Vec<f64>], at: &str, budget: &mut usize) -> Result<Vec<Pos>> {
    *budget = budget.saturating_add(raw.len());
    if *budget > MAX_POSITIONS {
        return Err(ArtifactError::limit(format!(
            "more than {MAX_POSITIONS} positions in the file"
        )));
    }
    raw.iter()
        .enumerate()
        .map(|(i, p)| position(p, &format!("{at}[{i}]")))
        .collect()
}

fn ring(raw: &[Vec<f64>], at: &str, budget: &mut usize) -> Result<Vec<Pos>> {
    let mut ring = positions(raw, at, budget)?;
    if let (Some(first), Some(last)) = (ring.first().copied(), ring.last().copied())
        && (first.lon != last.lon || first.lat != last.lat)
    {
        ring.push(first);
    }
    if ring.len() < 4 {
        return Err(ArtifactError::spec(
            at,
            "a polygon ring needs at least 3 distinct positions",
        ));
    }
    Ok(ring)
}

fn timestamp(raw: &str, at: &str) -> Result<Timestamp> {
    Timestamp::parse(raw).ok_or_else(|| {
        ArtifactError::spec(
            at,
            format!("`{raw}` is not an RFC 3339 time such as 2026-12-18T09:30:00Z"),
        )
    })
}

fn validate(spec: &Spec) -> Result<Vec<Item>> {
    if spec.features.is_empty() {
        return Err(ArtifactError::spec(
            "features",
            "needs at least one feature",
        ));
    }
    if spec.features.len() > MAX_FEATURES {
        return Err(ArtifactError::limit(format!(
            "more than {MAX_FEATURES} features"
        )));
    }
    let mut budget = 0usize;
    let mut items = Vec::with_capacity(spec.features.len());
    for (index, feature) in spec.features.iter().enumerate() {
        let at = |field: &str| format!("features[{index}].{field}");
        let coords = at("coordinates");
        let geom = match (feature.kind, &feature.coordinates) {
            (GeometryType::Point, Coordinates::Position(raw)) => {
                budget = budget.saturating_add(1);
                let mut pos = position(raw, &coords)?;
                if let Some(elevation) = feature.elevation {
                    if pos.ele.is_some() {
                        return Err(ArtifactError::spec(
                            at("elevation"),
                            "give the elevation either here or as the third coordinate, not both",
                        ));
                    }
                    if !elevation.is_finite() {
                        return Err(ArtifactError::spec(at("elevation"), "must be finite"));
                    }
                    pos.ele = Some(elevation);
                }
                Geom::Point(pos)
            }
            (GeometryType::Point, _) => {
                return Err(ArtifactError::spec(
                    coords,
                    "a point takes one position: [longitude, latitude]",
                ));
            }
            (GeometryType::Line, Coordinates::Positions(raw)) => {
                if raw.len() < 2 {
                    return Err(ArtifactError::spec(
                        coords,
                        "a line needs at least 2 positions",
                    ));
                }
                Geom::Line(positions(raw, &coords, &mut budget)?)
            }
            (GeometryType::Line, _) => {
                return Err(ArtifactError::spec(
                    coords,
                    "a line takes a list of positions: [[lon, lat], [lon, lat], ...]",
                ));
            }
            (GeometryType::Polygon, Coordinates::Positions(raw)) => {
                Geom::Polygon(vec![ring(raw, &coords, &mut budget)?])
            }
            (GeometryType::Polygon, Coordinates::Rings(rings)) => {
                if rings.is_empty() {
                    return Err(ArtifactError::spec(coords, "a polygon needs a ring"));
                }
                if rings.len() > MAX_RINGS {
                    return Err(ArtifactError::limit(format!(
                        "{coords} has more than {MAX_RINGS} rings"
                    )));
                }
                Geom::Polygon(
                    rings
                        .iter()
                        .enumerate()
                        .map(|(i, r)| ring(r, &format!("{coords}[{i}]"), &mut budget))
                        .collect::<Result<_>>()?,
                )
            }
            (GeometryType::Polygon, Coordinates::Position(_)) => {
                return Err(ArtifactError::spec(
                    coords,
                    "a polygon takes rings: [[[lon, lat], [lon, lat], [lon, lat]]]",
                ));
            }
        };
        if budget > MAX_POSITIONS {
            return Err(ArtifactError::limit(format!(
                "more than {MAX_POSITIONS} positions in the file"
            )));
        }
        if feature.elevation.is_some() && !matches!(geom, Geom::Point(_)) {
            return Err(ArtifactError::spec(
                at("elevation"),
                "only points take `elevation`; give lines a third value per position",
            ));
        }
        let time = match (&feature.time, &geom) {
            (None, _) => None,
            (Some(raw), Geom::Point(_)) => Some(timestamp(raw, &at("time"))?),
            (Some(_), _) => {
                return Err(ArtifactError::spec(
                    at("time"),
                    "only points take `time`; lines take `times`, one per position",
                ));
            }
        };
        let times = match (&feature.times, &geom) {
            (None, _) => Vec::new(),
            (Some(raw), Geom::Line(line)) => {
                if raw.len() != line.len() {
                    return Err(ArtifactError::spec(
                        at("times"),
                        format!(
                            "has {} times for {} positions; give one per position",
                            raw.len(),
                            line.len()
                        ),
                    ));
                }
                raw.iter()
                    .enumerate()
                    .map(|(i, t)| timestamp(t, &format!("{}[{i}]", at("times"))))
                    .collect::<Result<_>>()?
            }
            (Some(_), _) => {
                return Err(ArtifactError::spec(at("times"), "only lines take `times`"));
            }
        };
        items.push(Item {
            name: feature.name.clone(),
            description: feature.description.clone(),
            geom,
            time,
            times,
        });
    }
    Ok(items)
}

fn geo_position(pos: &Pos) -> geojson::Position {
    match pos.ele {
        Some(ele) => vec![pos.lon, pos.lat, ele].into(),
        None => [pos.lon, pos.lat].into(),
    }
}

fn geojson(spec: &Spec, items: &[Item]) -> Result<String> {
    use geojson::{Feature, FeatureCollection, Geometry, GeometryValue};
    let features = items.iter().map(|item| {
        let value = match &item.geom {
            Geom::Point(p) => GeometryValue::new_point(geo_position(p)),
            Geom::Line(line) => GeometryValue::new_line_string(line.iter().map(geo_position)),
            Geom::Polygon(rings) => GeometryValue::new_polygon(
                rings
                    .iter()
                    .map(|r| r.iter().map(geo_position).collect::<Vec<_>>()),
            ),
        };
        let mut feature = Feature::from(Geometry::new(value));
        if let Some(name) = &item.name {
            feature.set_property("name", name.as_str());
        }
        if let Some(description) = &item.description {
            feature.set_property("description", description.as_str());
        }
        if let Some(time) = &item.time {
            feature.set_property("time", time.rfc3339());
        }
        if !item.times.is_empty() {
            let times: Vec<String> = item.times.iter().map(Timestamp::rfc3339).collect();
            feature.set_property("times", times);
        }
        feature
    });
    let mut collection = FeatureCollection::new(features);
    let mut members = serde_json::Map::new();
    if let Some(name) = &spec.name {
        members.insert("name".into(), name.as_str().into());
    }
    if let Some(description) = &spec.description {
        members.insert("description".into(), description.as_str().into());
    }
    if !members.is_empty() {
        collection.foreign_members = Some(members);
    }
    let mut text = serde_json::to_string_pretty(&collection)
        .map_err(|error| ArtifactError::failed(format!("GeoJSON encoding failed: {error}")))?;
    text.push('\n');
    Ok(text)
}

fn number(value: f64) -> String {
    format!("{value}")
}

fn gpx_point(xml: &mut XmlWriter, tag: &'static str, pos: &Pos, time: Option<&Timestamp>) {
    let (lat, lon) = (number(pos.lat), number(pos.lon));
    let attrs = [("lat", lat.as_str()), ("lon", lon.as_str())];
    if pos.ele.is_none() && time.is_none() {
        xml.empty(tag, &attrs);
        return;
    }
    xml.open(tag, &attrs);
    if let Some(ele) = pos.ele {
        xml.element("ele", &[], &number(ele));
    }
    if let Some(time) = time {
        xml.element("time", &[], &time.rfc3339());
    }
    xml.close();
}

fn gpx_labels(xml: &mut XmlWriter, item: &Item) {
    if let Some(name) = &item.name {
        xml.element("name", &[], name);
    }
    if let Some(description) = &item.description {
        xml.element("desc", &[], description);
    }
}

fn gpx(spec: &Spec, items: &[Item]) -> Result<String> {
    if let Some(index) = items
        .iter()
        .position(|i| matches!(i.geom, Geom::Polygon(_)))
    {
        return Err(ArtifactError::spec(
            format!("features[{index}].type"),
            "GPX has no polygons; write .geojson or .kml, or give the outline as a line",
        ));
    }
    let mut xml = XmlWriter::new(true);
    xml.open(
        "gpx",
        &[
            ("version", "1.1"),
            ("creator", "nod-artifacts"),
            ("xmlns", "http://www.topografix.com/GPX/1/1"),
        ],
    );
    if spec.name.is_some() || spec.description.is_some() {
        xml.open("metadata", &[]);
        if let Some(name) = &spec.name {
            xml.element("name", &[], name);
        }
        if let Some(description) = &spec.description {
            xml.element("desc", &[], description);
        }
        xml.close();
    }
    // GPX 1.1 orders the children: every wpt, then rte, then trk.
    for item in items {
        if let Geom::Point(pos) = &item.geom {
            let (lat, lon) = (number(pos.lat), number(pos.lon));
            xml.open("wpt", &[("lat", lat.as_str()), ("lon", lon.as_str())]);
            if let Some(ele) = pos.ele {
                xml.element("ele", &[], &number(ele));
            }
            if let Some(time) = &item.time {
                xml.element("time", &[], &time.rfc3339());
            }
            gpx_labels(&mut xml, item);
            xml.close();
        }
    }
    let lines = items.iter().filter_map(|item| match &item.geom {
        Geom::Line(line) => Some((item, line)),
        _ => None,
    });
    for (item, line) in lines {
        match spec.gpx_lines {
            GpxLines::Route => {
                xml.open("rte", &[]);
                gpx_labels(&mut xml, item);
                for (i, pos) in line.iter().enumerate() {
                    gpx_point(&mut xml, "rtept", pos, item.times.get(i));
                }
                xml.close();
            }
            GpxLines::Track => {
                xml.open("trk", &[]);
                gpx_labels(&mut xml, item);
                xml.open("trkseg", &[]);
                for (i, pos) in line.iter().enumerate() {
                    gpx_point(&mut xml, "trkpt", pos, item.times.get(i));
                }
                xml.close();
                xml.close();
            }
        }
    }
    Ok(xml.finish())
}

fn kml_coordinates(positions: &[Pos]) -> String {
    positions
        .iter()
        .map(|p| match p.ele {
            Some(ele) => format!("{},{},{}", number(p.lon), number(p.lat), number(ele)),
            None => format!("{},{}", number(p.lon), number(p.lat)),
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn kml(spec: &Spec, items: &[Item]) -> String {
    let mut xml = XmlWriter::new(true);
    xml.open("kml", &[("xmlns", "http://www.opengis.net/kml/2.2")]);
    xml.open("Document", &[]);
    if let Some(name) = &spec.name {
        xml.element("name", &[], name);
    }
    if let Some(description) = &spec.description {
        xml.element("description", &[], description);
    }
    for item in items {
        xml.open("Placemark", &[]);
        if let Some(name) = &item.name {
            xml.element("name", &[], name);
        }
        if let Some(description) = &item.description {
            xml.element("description", &[], description);
        }
        if let Some(time) = &item.time {
            xml.open("TimeStamp", &[]);
            xml.element("when", &[], &time.rfc3339());
            xml.close();
        }
        if let (Some(first), Some(last)) = (item.times.first(), item.times.last()) {
            xml.open("TimeSpan", &[]);
            xml.element("begin", &[], &first.rfc3339());
            xml.element("end", &[], &last.rfc3339());
            xml.close();
        }
        match &item.geom {
            Geom::Point(pos) => {
                xml.open("Point", &[]);
                xml.element(
                    "coordinates",
                    &[],
                    &kml_coordinates(std::slice::from_ref(pos)),
                );
                xml.close();
            }
            Geom::Line(line) => {
                xml.open("LineString", &[]);
                xml.element("coordinates", &[], &kml_coordinates(line));
                xml.close();
            }
            Geom::Polygon(rings) => {
                xml.open("Polygon", &[]);
                for (i, ring) in rings.iter().enumerate() {
                    xml.open(
                        if i == 0 {
                            "outerBoundaryIs"
                        } else {
                            "innerBoundaryIs"
                        },
                        &[],
                    );
                    xml.open("LinearRing", &[]);
                    xml.element("coordinates", &[], &kml_coordinates(ring));
                    xml.close();
                    xml.close();
                }
                xml.close();
            }
        }
        xml.close();
    }
    xml.finish()
}

#[cfg(test)]
mod tests {
    use super::super::xml_util::parse;
    use super::*;

    const HOSTILE: &str = "<b>Café</b> & \"quotes\" ]]> <script>x</script>";

    fn spec(value: serde_json::Value) -> Spec {
        crate::kind::parse_spec(value).unwrap()
    }

    fn sample() -> serde_json::Value {
        serde_json::json!({
            "name": HOSTILE,
            "features": [
                { "type": "point", "name": "Eiffel Tower", "description": HOSTILE,
                  "coordinates": [2.2945, 48.8584], "elevation": 35.5,
                  "time": "2026-12-18T10:30:00+01:00" },
                { "type": "line", "name": "Walk",
                  "coordinates": [[2.29, 48.85], [2.30, 48.86, 40.0], [2.31, 48.87]],
                  "times": ["2026-12-18T09:00:00Z", "2026-12-18T09:10:00Z", "2026-12-18T09:20:00Z"] },
                { "type": "polygon", "name": "Park",
                  "coordinates": [[[2.0, 48.0], [2.1, 48.0], [2.1, 48.1]],
                                  [[2.02, 48.02], [2.03, 48.02], [2.03, 48.03], [2.02, 48.02]]] }
            ]
        })
    }

    #[test]
    fn geojson_parses_back_with_the_geojson_crate() {
        let text = render(spec(sample()), "geojson").unwrap();
        let parsed: geojson::GeoJson = text.parse().unwrap();
        let geojson::GeoJson::FeatureCollection(collection) = parsed else {
            panic!("not a feature collection");
        };
        assert_eq!(collection.features.len(), 3);
        let point = &collection.features[0];
        assert_eq!(
            point.property("description").and_then(|v| v.as_str()),
            Some(HOSTILE)
        );
        assert_eq!(
            point.property("time").and_then(|v| v.as_str()),
            Some("2026-12-18T09:30:00Z")
        );
        match &point.geometry.as_ref().unwrap().value {
            geojson::GeometryValue::Point { coordinates } => {
                assert_eq!(coordinates.as_slice(), &[2.2945, 48.8584, 35.5]);
            }
            other => panic!("{other:?}"),
        }
        match &collection.features[2].geometry.as_ref().unwrap().value {
            geojson::GeometryValue::Polygon { coordinates } => {
                assert_eq!(coordinates.len(), 2);
                // The open outer ring was closed.
                assert_eq!(coordinates[0].len(), 4);
                assert_eq!(coordinates[0][0], coordinates[0][3]);
            }
            other => panic!("{other:?}"),
        }
        let members = collection.foreign_members.unwrap();
        assert_eq!(members["name"], HOSTILE);
    }

    #[test]
    fn gpx_has_waypoints_tracks_and_escaped_text() {
        let mut value = sample();
        value["features"].as_array_mut().unwrap().pop();
        let text = render(spec(value.clone()), "gpx").unwrap();
        let document = parse(&text);
        let root = document.root_element();
        assert!(root.has_tag_name(("http://www.topografix.com/GPX/1/1", "gpx")));
        let wpt = root.descendants().find(|n| n.has_tag_name("wpt")).unwrap();
        assert_eq!(wpt.attribute("lat"), Some("48.8584"));
        assert_eq!(wpt.attribute("lon"), Some("2.2945"));
        let desc = wpt.children().find(|n| n.has_tag_name("desc")).unwrap();
        assert_eq!(desc.text(), Some(HOSTILE));
        let names: Vec<_> = root
            .children()
            .filter(|n| n.is_element())
            .map(|n| n.tag_name().name())
            .collect();
        assert_eq!(names, ["metadata", "wpt", "trk"]);
        let points: Vec<_> = root
            .descendants()
            .filter(|n| n.has_tag_name("trkpt"))
            .collect();
        assert_eq!(points.len(), 3);
        let time = points[1].children().find(|n| n.has_tag_name("time"));
        assert_eq!(time.and_then(|t| t.text()), Some("2026-12-18T09:10:00Z"));

        value["gpx_lines"] = "route".into();
        let route = render(spec(value), "gpx").unwrap();
        let document = parse(&route);
        assert_eq!(
            document
                .descendants()
                .filter(|n| n.has_tag_name("rtept"))
                .count(),
            3
        );
        assert!(!route.contains("<trk>"));
    }

    #[test]
    fn gpx_refuses_polygons_with_the_feature_path() {
        let error = render(spec(sample()), "gpx").unwrap_err();
        assert!(error.to_string().contains("features[2].type"), "{error}");
        assert!(error.to_string().contains("GPX has no polygons"));
    }

    #[test]
    fn kml_has_placemarks_with_lon_lat_coordinates() {
        let text = render(spec(sample()), "kml").unwrap();
        let document = parse(&text);
        let placemarks: Vec<_> = document
            .descendants()
            .filter(|n| n.has_tag_name("Placemark"))
            .collect();
        assert_eq!(placemarks.len(), 3);
        let point = placemarks[0]
            .descendants()
            .find(|n| n.has_tag_name("coordinates"))
            .unwrap();
        assert_eq!(point.text(), Some("2.2945,48.8584,35.5"));
        let description = placemarks[0]
            .children()
            .find(|n| n.has_tag_name("description"))
            .unwrap();
        assert_eq!(description.text(), Some(HOSTILE));
        assert_eq!(
            placemarks[2]
                .descendants()
                .filter(|n| n.has_tag_name("innerBoundaryIs"))
                .count(),
            1
        );
        let name = document
            .root_element()
            .descendants()
            .find(|n| n.has_tag_name("name"))
            .unwrap();
        assert_eq!(name.text(), Some(HOSTILE));
    }

    fn error_for(feature: serde_json::Value) -> String {
        let value = serde_json::json!({ "features": [feature] });
        match crate::kind::parse_spec::<Spec>(value) {
            Ok(spec) => render(spec, "geojson").unwrap_err().to_string(),
            Err(error) => error.to_string(),
        }
    }

    #[test]
    fn bad_coordinates_and_mismatched_fields_are_spec_errors() {
        let swapped =
            error_for(serde_json::json!({ "type": "point", "coordinates": [48.8, 200.0] }));
        assert!(swapped.contains("features[0].coordinates"), "{swapped}");
        assert!(swapped.contains("latitude 200"), "{swapped}");
        let lon = error_for(serde_json::json!({ "type": "point", "coordinates": [-181.0, 0.0] }));
        assert!(lon.contains("longitude"), "{lon}");
        let short = error_for(serde_json::json!({ "type": "line", "coordinates": [[0.0, 0.0]] }));
        assert!(short.contains("at least 2"), "{short}");
        let shape = error_for(serde_json::json!({ "type": "point", "coordinates": [[0.0, 0.0]] }));
        assert!(shape.contains("one position"), "{shape}");
        let ring = error_for(
            serde_json::json!({ "type": "polygon", "coordinates": [[0.0, 0.0], [1.0, 1.0]] }),
        );
        assert!(ring.contains("3 distinct"), "{ring}");
        let times = error_for(serde_json::json!({
            "type": "line", "coordinates": [[0.0, 0.0], [1.0, 1.0]], "times": ["2026-01-01"]
        }));
        assert!(times.contains("one per position"), "{times}");
        let time = error_for(serde_json::json!({
            "type": "point", "coordinates": [0.0, 0.0], "time": "yesterday"
        }));
        assert!(time.contains("features[0].time"), "{time}");
        let both = error_for(serde_json::json!({
            "type": "point", "coordinates": [0.0, 0.0, 1.0], "elevation": 2.0
        }));
        assert!(both.contains("not both"), "{both}");
        let empty = render(spec(serde_json::json!({ "features": [] })), "kml").unwrap_err();
        assert!(empty.to_string().contains("features"));
    }

    #[test]
    fn position_cap_is_a_limit_error() {
        let line: Vec<[f64; 2]> = vec![[0.0, 0.0]; MAX_POSITIONS + 1];
        let error = render(
            spec(serde_json::json!({ "features": [{ "type": "line", "coordinates": line }] })),
            "gpx",
        )
        .unwrap_err();
        assert!(matches!(error, ArtifactError::Limit { .. }), "{error}");
    }
}
