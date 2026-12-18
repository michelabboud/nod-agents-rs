// The `template` kind, business card: one 85 × 55 mm page.
#let d = json("/data.json")
#let accent = rgb("#1f4e79")

#set document(title: d.meta_title, author: d.name)
#set page(width: 85mm, height: 55mm, margin: (x: 6mm, y: 5mm))
#set text(font: d.fonts, size: 7pt, lang: d.lang)

#grid(
  rows: (auto, 1fr, auto),
  {
    text(size: 13pt, weight: "bold", [#d.name])
    if d.title != none {
      linebreak()
      text(size: 8pt, fill: accent, [#d.title])
    }
  },
  [],
  {
    if d.company != none {
      text(size: 8.5pt, weight: "bold", [#d.company])
      if d.tagline != none {
        linebreak()
        text(size: 6.5pt, fill: luma(100), style: "italic", [#d.tagline])
      }
      v(0.3em)
      line(length: 100%, stroke: 0.6pt + accent)
      v(0.2em)
    }
    grid(
      columns: (auto, 1fr),
      column-gutter: 0.8em,
      row-gutter: 0.35em,
      ..d.contacts.map(c => (text(fill: luma(110), [#c.label]), [#c.value])).flatten(),
    )
  },
)
