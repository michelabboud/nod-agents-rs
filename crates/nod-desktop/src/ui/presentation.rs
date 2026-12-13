//! Text and artifact previews for the server's structured chat answers.

use serde_json::Value;
use uuid::Uuid;

#[derive(Default)]
pub(super) struct PresentationContent {
    pub lines: Vec<String>,
    pub images: Vec<(Uuid, String)>,
}

fn text(value: &Value) -> Option<&str> {
    value.as_str().filter(|s| !s.trim().is_empty())
}

fn list(value: &Value) -> &[Value] {
    value.as_array().map_or(&[], Vec::as_slice)
}

fn fields(value: &Value, keys: &[&str], separator: &str) -> String {
    keys.iter()
        .filter_map(|key| text(&value[*key]))
        .collect::<Vec<_>>()
        .join(separator)
}

impl PresentationContent {
    fn line(&mut self, line: impl Into<String>) {
        let line = line.into();
        if !line.trim().is_empty() {
            self.lines.push(line);
        }
    }

    fn field(&mut self, label: &str, value: &Value) {
        if let Some(value) = text(value) {
            self.line(format!("{label} · {value}"));
        }
    }

    fn image(&mut self, value: &Value) {
        if let Some(id) = text(&value["artifactId"]).and_then(|id| Uuid::parse_str(id).ok()) {
            let alt = text(&value["alt"]).unwrap_or("Image");
            if !self.images.iter().any(|(image_id, _)| *image_id == id) {
                self.images.push((id, alt.to_string()));
            }
        } else if let Some(url) = text(value) {
            self.line(url);
        } else if let Some(alt) = text(&value["alt"]) {
            self.line(alt);
        }
    }

    fn items(&mut self, value: &Value) {
        let items = if value["type"] == "flights" {
            &value["options"]
        } else {
            &value["items"]
        };
        for (index, item) in list(items).iter().enumerate() {
            let heading = fields(
                item,
                &[
                    "title", "label", "badge", "sub", "value", "valueSub", "price", "cabin",
                ],
                " · ",
            );
            if value["ranked"] == true && !heading.is_empty() {
                self.line(format!("{}. {heading}", index + 1));
            } else {
                self.line(heading);
            }
            if item["recommended"] == true {
                self.line("Recommended");
            }
            self.line(fields(item, &["detail", "warning", "url"], "\n"));
            self.line(fields(&item["status"], &["label"], ""));
            self.line(
                list(&item["tags"])
                    .iter()
                    .filter_map(text)
                    .collect::<Vec<_>>()
                    .join(" · "),
            );
            for fact in list(&item["facts"]) {
                self.line(fields(fact, &["label", "value"], " · "));
            }
            let place = |v: &Value| fields(v, &["place", "time", "note"], " ");
            let route = &item["route"];
            if route.is_object() {
                let mut places = vec![place(&route["from"])];
                places.extend(
                    list(&route["middle"])
                        .iter()
                        .filter_map(text)
                        .map(str::to_string),
                );
                places.push(place(&route["to"]));
                self.line(places.join(" → "));
                self.line(fields(route, &["duration"], ""));
                for stop in list(&route["stops"]) {
                    self.line(fields(stop, &["label", "place", "detail"], " · "));
                }
            }
            for journey in list(&item["journeys"]) {
                self.line(fields(journey, &["label", "summary"], " · "));
                for leg in list(&journey["legs"]) {
                    self.line(format!("{} → {}", place(&leg["from"]), place(&leg["to"])));
                    self.line(fields(leg, &["name", "detail", "after"], " · "));
                }
            }
            if let (Some(lat), Some(lon)) = (
                item["location"]["latitude"].as_f64(),
                item["location"]["longitude"].as_f64(),
            ) {
                self.line(format!("Location · {lat}, {lon}"));
            }
            self.image(&item["image"]);
        }
    }

    fn comparison(&mut self, value: &Value) {
        let columns = list(&value["columns"]);
        let names = columns
            .iter()
            .map(|column| {
                text(column)
                    .or_else(|| text(&column["label"]))
                    .unwrap_or("Option")
            })
            .collect::<Vec<_>>();
        for (column, name) in columns.iter().zip(&names) {
            if column.is_object() {
                self.line(fields(column, &["label", "sub", "url"], " · "));
                self.image(&column["image"]);
            } else {
                self.line(*name);
            }
        }
        for row in list(&value["rows"]) {
            if let Some(label) = text(&row["label"]) {
                self.line(label);
            }
            for (index, (name, entry)) in names.iter().zip(list(&row["values"])).enumerate() {
                if let Some(entry) = text(entry) {
                    let best = if row["best"].as_u64() == Some(index as u64) {
                        " (best)"
                    } else {
                        ""
                    };
                    self.line(format!("{name} · {entry}{best}"));
                }
            }
        }
        if let Some(winner) = value["winner"]
            .as_u64()
            .and_then(|i| usize::try_from(i).ok())
            .and_then(|i| names.get(i))
        {
            self.line(format!("Preferred option · {winner}"));
        }
        self.line(fields(value, &["verdict"], ""));
    }

    fn seats(&mut self, value: &Value) {
        self.line(fields(value, &["flight", "aircraft"], " · "));
        self.line(fields(&value["coverage"], &["description"], ""));
        let sections = list(&value["sections"]);
        for section in sections {
            self.line(fields(section, &["name", "deck"], " · "));
            for row in list(&section["rows"]) {
                let groups = list(&row["groups"])
                    .iter()
                    .map(|group| {
                        list(group)
                            .iter()
                            .filter(|seat| !seat.is_null())
                            .map(|seat| fields(seat, &["label", "status", "price", "note"], " "))
                            .collect::<Vec<_>>()
                            .join(", ")
                    })
                    .collect::<Vec<_>>()
                    .join("  |  ");
                if let Some(label) = text(&row["label"]) {
                    self.line(format!("Row {label} · {groups}"));
                }
            }
        }
        let recommended = &value["recommended"];
        if let Some(label) = text(&recommended["seatLabel"]) {
            let section = sections
                .iter()
                .find(|section| section["id"] == recommended["sectionId"]);
            let section_name = section.and_then(|s| text(&s["name"])).unwrap_or_default();
            self.line(format!("Recommended seat · {label} {section_name}"));
        }
    }

    fn diagram(&mut self, value: &Value) {
        let nodes = list(&value["nodes"]);
        let node_label = |key: &Value| {
            nodes
                .iter()
                .find(|node| node["id"] == *key)
                .and_then(|node| text(&node["label"]))
        };
        for node in nodes {
            self.line(fields(node, &["label", "detail"], " · "));
        }
        for edge in list(&value["edges"]) {
            let from = node_label(&edge["from"]).or_else(|| text(&edge["from"]));
            let to = node_label(&edge["to"]).or_else(|| text(&edge["to"]));
            if let (Some(from), Some(to)) = (from, to) {
                if let Some(label) = text(&edge["label"]) {
                    self.line(format!("{from} → {to} · {label}"));
                } else {
                    self.line(format!("{from} → {to}"));
                }
            }
        }
    }
}

pub(super) fn content(value: &Value) -> PresentationContent {
    let mut card = PresentationContent::default();
    if let Some(caption) = text(&value["caption"]) {
        card.line(caption);
    }
    match value["type"].as_str() {
        Some("facts") => {
            card.line(fields(&value["status"], &["label"], ""));
            card.line(fields(&value["reference"], &["label", "value"], " · "));
            for fact in list(&value["stats"]).iter().chain(list(&value["items"])) {
                card.line(fields(fact, &["label", "value", "sub"], " · "));
            }
            card.line(fields(&value["action"], &["label", "url"], " · "));
        }
        Some("items" | "flights") => {
            card.line(fields(value, &["label"], ""));
            card.items(value);
        }
        Some("schedule") => {
            for item in list(&value["items"]) {
                let time = fields(item, &["start", "end"], "–");
                let day = fields(item, &["day"], "");
                let title = fields(item, &["title"], "");
                card.line(
                    [day, time, title]
                        .into_iter()
                        .filter(|s| !s.is_empty())
                        .collect::<Vec<_>>()
                        .join(" · "),
                );
                card.line(fields(item, &["detail"], ""));
                if item["quiet"] == true {
                    card.line("Quiet time");
                }
                if item["clash"] == true {
                    card.line("Scheduling conflict");
                }
            }
        }
        Some("compare") => card.comparison(value),
        Some("draft") => {
            card.line(fields(value, &["status", "via", "when"], " · "));
            card.field("From", &value["from"]);
            for (key, label) in [("to", "To"), ("cc", "Cc"), ("attachments", "Attachments")] {
                let entries = list(&value[key])
                    .iter()
                    .filter_map(text)
                    .collect::<Vec<_>>();
                if !entries.is_empty() {
                    card.line(format!("{label} · {}", entries.join(", ")));
                }
            }
            card.field("Subject", &value["subject"]);
            card.line(fields(value, &["body", "open"], "\n"));
        }
        Some("image") => card.image(value),
        Some("seats") => card.seats(value),
        Some("apps") => {
            for service in list(&value["services"]).iter().filter_map(text) {
                card.line(service);
            }
        }
        Some("diagram") => card.diagram(value),
        Some("bug-report") => card.line(fields(value, &["summary"], "")),
        _ => {}
    }
    card.line(fields(value, &["note"], ""));
    card.field("As of", &value["asOf"]);
    for source in list(&value["sources"]) {
        card.line(fields(source, &["label", "url"], " · "));
    }
    card
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn presentation_kinds_supply_their_content_to_the_card() {
        let options = [
            (
                json!({"type":"items","items":[{"title":"Coastal train","value":"$44"}]}),
                "Coastal train · $44",
            ),
            (
                json!({"type":"schedule","items":[{"day":"Tuesday","start":"10:00","title":"Review"}]}),
                "Tuesday · 10:00 · Review",
            ),
            (
                json!({"type":"facts","stats":[{"label":"Orders","value":"24"}]}),
                "Orders · 24",
            ),
            (
                json!({"type":"compare","columns":["Rail","Air"],"rows":[{"label":"Time","values":["18 min","5 min"]}]}),
                "Rail · 18 min",
            ),
            (
                json!({"type":"draft","status":"draft","to":["owner@example.org"],"body":"Your appointment is confirmed."}),
                "Your appointment is confirmed.",
            ),
            (
                json!({"type":"seats","sections":[{"id":"main","name":"Main","rows":[{"label":"12","groups":[[{"label":"12A","status":"available","price":"$20"}]]}]}]}),
                "Row 12 · 12A available $20",
            ),
            (
                json!({"type":"apps","services":["google_calendar"]}),
                "google_calendar",
            ),
            (
                json!({"type":"diagram","nodes":[{"id":"a","label":"Import"},{"id":"b","label":"Export"}],"edges":[{"from":"a","to":"b","label":"CSV"}]}),
                "Import → Export · CSV",
            ),
            (
                json!({"type":"bug-report","summary":"Export stopped responding"}),
                "Export stopped responding",
            ),
        ];
        for (presentation, expected) in options {
            let lines = content(&presentation).lines;
            assert!(
                lines.iter().any(|line| line == expected),
                "{} lost {expected:?}: {lines:?}",
                presentation["type"]
            );
        }

        let image_id = Uuid::new_v4();
        let image = content(&json!({"type":"image","artifactId":image_id,"alt":"Sales chart"}));
        assert_eq!(image.images, vec![(image_id, "Sales chart".into())]);
    }
}
