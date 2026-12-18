// The `template` kind, certificate: one landscape page.
#import "/common.typ": runs

#let d = json("/data.json")
#let accent = rgb("#8a6d1d")

#set document(title: d.meta_title, author: d.issuer)
#set page(paper: d.paper, flipped: true, margin: 1.4cm)
#set text(font: d.fonts, lang: d.lang)

#block(
  width: 100%,
  height: 100%,
  stroke: 2.5pt + accent,
  inset: 6pt,
  block(
    width: 100%,
    height: 100%,
    stroke: 0.8pt + accent,
    inset: (x: 2.2cm, y: 1.4cm),
    align(center + horizon, {
      text(size: 30pt, weight: "bold", fill: accent, runs(d.title))
      v(1.2em)
      if d.subtitle != none {
        text(size: 12pt, fill: luma(90), runs(d.subtitle))
        v(0.8em)
      }
      text(size: 26pt, style: "italic", [#d.recipient])
      v(0.3em)
      line(length: 45%, stroke: 0.6pt + accent)
      v(0.8em)
      block(width: 80%, text(size: 12pt, runs(d.body)))
      v(1.6em)
      text(size: 11pt, [#d.issuer])
      if d.date != none {
        text(size: 11pt, fill: luma(90), [ · #d.date])
      }
      if d.signatures.len() > 0 {
        v(2.4em)
        grid(
          columns: d.signatures.len() * (1fr,),
          column-gutter: 1.5cm,
          ..d.signatures.map(s => {
            line(length: 80%, stroke: 0.6pt + luma(60))
            text(weight: "bold", [#s.name])
            if s.role != none {
              linebreak()
              text(size: 9pt, fill: luma(90), [#s.role])
            }
          }),
        )
      }
    }),
  ),
)
