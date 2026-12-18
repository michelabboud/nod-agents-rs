// The `template` kind, invoice. Every amount arrives already computed and
// formatted by the tool; this file only lays it out.
#import "/common.typ": runs, lines

#let d = json("/data.json")
#let l = d.labels
#let accent = rgb("#1f4e79")

#set document(title: d.meta_title, author: d.seller.name)
#set page(paper: d.paper, margin: (x: 2cm, top: 2cm, bottom: 2.2cm))
#set text(font: d.fonts, size: 9.5pt, lang: d.lang)
#set par(leading: 0.6em)

#let party(label, p) = block({
  text(size: 8pt, fill: luma(110), upper(label))
  linebreak()
  text(weight: "bold", [#p.name])
  if p.lines.len() > 0 {
    linebreak()
    lines(p.lines)
  }
})

#grid(
  columns: (1fr, auto),
  align: (start + top, end + top),
  {
    if d.logo != none { image(d.logo, height: 1.6cm); v(0.3em) }
    party(l.from, d.seller)
  },
  {
    text(size: 22pt, weight: "bold", fill: accent, [#d.title])
    v(0.4em)
    grid(
      columns: 2,
      column-gutter: 1em,
      row-gutter: 0.45em,
      align: (end, start),
      text(fill: luma(110), [#l.number]), text(weight: "bold", [#d.number]),
      text(fill: luma(110), [#l.issue_date]), [#d.issue_date],
      ..(if d.due_date != none { (text(fill: luma(110), [#l.due_date]), [#d.due_date]) } else { () }),
    )
  },
)

#v(1.2em)
#party(l.bill_to, d.buyer)
#v(1.2em)

#table(
  columns: (1fr, auto, auto, auto, auto),
  align: (start, end, end, end, end),
  stroke: (x, y) => if y == 0 { (bottom: 0.8pt + accent) } else { (bottom: 0.4pt + luma(210)) },
  inset: (x: 6pt, y: 5pt),
  table.header(
    text(weight: "bold", [#l.description]),
    text(weight: "bold", [#l.quantity]),
    text(weight: "bold", [#l.unit_price]),
    text(weight: "bold", [#l.tax]),
    text(weight: "bold", [#l.amount]),
  ),
  ..d.items.map(item => (
    runs(item.description),
    [#item.quantity],
    [#item.unit_price],
    [#item.tax_rate],
    [#item.amount],
  )).flatten(),
)

#align(end, block(width: 55%, table(
  columns: (1fr, auto),
  align: (start, end),
  stroke: none,
  inset: (x: 6pt, y: 4pt),
  [#l.subtotal], [#d.subtotal],
  ..d.taxes.map(t => ([#t.label], [#t.amount])).flatten(),
  table.hline(stroke: 0.8pt + accent),
  text(weight: "bold", size: 11pt, [#l.total]),
  text(weight: "bold", size: 11pt, [#d.total]),
)))

#if d.payment.len() > 0 {
  v(1.2em)
  text(weight: "bold", [#l.payment])
  linebreak()
  lines(d.payment)
}

#if d.notes != none {
  v(1em)
  block(fill: luma(246), inset: 8pt, radius: 3pt, width: 100%, runs(d.notes))
}
