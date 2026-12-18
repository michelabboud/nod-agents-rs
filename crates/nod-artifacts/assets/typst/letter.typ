// The `template` kind, letter.
#import "/common.typ": runs, lines

#let d = json("/data.json")

#set document(title: d.meta_title, author: d.sender.name)
#set page(paper: d.paper, margin: (x: 2.5cm, top: 2.2cm, bottom: 2.5cm))
#set text(font: d.fonts, size: 11pt, lang: d.lang)
#set par(justify: true, leading: 0.68em, spacing: 1.1em)

#align(end, {
  text(weight: "bold", [#d.sender.name])
  if d.sender.lines.len() > 0 {
    linebreak()
    lines(d.sender.lines)
  }
})

#v(1.2em)
#block({
  [#d.recipient.name]
  if d.recipient.lines.len() > 0 {
    linebreak()
    lines(d.recipient.lines)
  }
})

#v(1em)
#if d.date != none { align(end, [#d.date]) }
#v(0.8em)

#if d.subject != none {
  text(weight: "bold", runs(d.subject))
  v(0.6em)
}

#if d.opening != none { par([#d.opening]) }

#for paragraph in d.body { par(runs(paragraph)) }

#v(0.8em)
#block(breakable: false, {
  [#d.closing]
  v(2.2em)
  [#d.signature]
})
