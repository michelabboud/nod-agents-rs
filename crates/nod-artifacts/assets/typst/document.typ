// The `pdf` kind: a document of blocks, read from `/data.json`.
#import "/common.typ": runs

#let d = json("/data.json")

#set document(title: d.meta_title) if d.meta_title != none
#set document(author: d.author) if d.author != none
#set page(
  paper: d.paper,
  flipped: d.flipped,
  margin: (x: 2.2cm, y: 2.4cm),
  numbering: if d.page_numbers { "1" } else { none },
  number-align: center,
)
#set text(font: d.fonts, size: 10.5pt, lang: d.lang)
#set par(justify: d.justify, leading: 0.68em, spacing: 1.1em)
#show raw: set text(font: d.mono_fonts, size: 9pt)
#show heading: set block(above: 1.4em, below: 0.8em)
#show heading.where(level: 1): set text(size: 17pt)
#show heading.where(level: 2): set text(size: 14pt)
#show heading.where(level: 3): set text(size: 12pt)
#show link: set text(fill: rgb("#1f5fbf"))
#show quote.where(block: true): it => block(
  stroke: (left: 2pt + luma(180)),
  inset: (left: 10pt, y: 4pt),
  emph(it.body),
)

#let render-list(ordered, items) = {
  let children = ()
  for item in items {
    children.push({
      runs(item.runs)
      if item.items.len() > 0 { render-list(ordered, item.items) }
    })
  }
  if ordered { enum(..children) } else { list(..children) }
}

#let block-of(b) = {
  if b.type == "heading" {
    heading(level: b.level, runs(b.runs))
  } else if b.type == "paragraph" {
    par(runs(b.runs))
  } else if b.type == "list" {
    render-list(b.ordered, b.items)
  } else if b.type == "table" {
    let cells = ()
    for row in b.rows {
      for cell in row { cells.push(runs(cell)) }
    }
    let header = if b.header.len() > 0 {
      (table.header(..b.header.map(cell => strong(runs(cell)))),)
    } else { () }
    let body = table(
      columns: b.columns,
      stroke: 0.5pt + luma(170),
      inset: 6pt,
      fill: (_, y) => if b.header.len() > 0 and y == 0 { luma(235) },
      ..header,
      ..cells,
    )
    if b.caption != none {
      figure(body, caption: runs(b.caption), kind: table)
    } else {
      block(body)
    }
  } else if b.type == "image" {
    let img = image(b.file, width: b.width * 100%)
    if b.caption != none {
      figure(img, caption: runs(b.caption))
    } else {
      align(center, img)
    }
  } else if b.type == "quote" {
    quote(block: true, runs(b.runs))
  } else if b.type == "code" {
    block(
      fill: luma(245),
      inset: 8pt,
      radius: 3pt,
      width: 100%,
      raw(b.text, block: true, lang: b.lang),
    )
  } else if b.type == "divider" {
    line(length: 100%, stroke: 0.6pt + luma(160))
  } else if b.type == "page_break" {
    pagebreak(weak: true)
  }
}

#if d.title != none or d.subtitle != none or d.author != none or d.date != none {
  align(center, block(below: 1.8em, {
    if d.title != none { text(size: 22pt, weight: "bold", runs(d.title)) }
    if d.subtitle != none {
      v(0.2em)
      text(size: 13pt, fill: luma(80), runs(d.subtitle))
    }
    let byline = (d.author, d.date).filter(x => x != none)
    if byline.len() > 0 {
      v(0.4em)
      text(size: 10pt, fill: luma(90), byline.map(x => [#x]).join([ · ]))
    }
  }))
}

#if d.toc {
  outline()
  pagebreak(weak: true)
}

#for b in d.blocks { block-of(b) }
