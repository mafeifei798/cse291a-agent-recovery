"""Typeset the Phase 2 manuscript with ReportLab. No model or database calls."""
from pathlib import Path
from types import SimpleNamespace
from xml.sax.saxutils import escape
import json
import re

from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER, TA_JUSTIFY
from reportlab.lib.styles import ParagraphStyle
from reportlab.pdfgen.canvas import Canvas
from reportlab.platypus import Image, Paragraph, Table, TableStyle
from trace_figure import draw

HERE = Path(__file__).resolve().parent
OUT = HERE.parent / 'rebuilt_report' if HERE.name == 'typesetting' else HERE
OUT.mkdir(exist_ok=True)
WIDTH = 406
LEFT = (612 - WIDTH) / 2

def styled(name, size, leading, font='Times-Roman', **kwargs):
    return ParagraphStyle(name, fontName=font, fontSize=size, leading=leading, **kwargs)

body = styled('body', 10, 12.3, alignment=TA_JUSTIFY)
caption = styled('caption', 9.4, 11.3)
heading = styled('heading', 12, 15, 'Times-Bold')
title = styled('title', 17.3, 21, 'Times-Bold', alignment=TA_CENTER)
author = styled('author', 10, 12, 'Times-Bold', alignment=TA_CENTER)
affiliation = styled('affiliation', 10, 12, alignment=TA_CENTER)
cell = styled('cell', 9.3, 11.2)
headcell = styled('headcell', 9.3, 11.2, 'Times-Bold')

def markup(s):
    return re.sub(r'\*\*(.*?)\*\*', r'<b>\1</b>', escape(s))

def tabulate(lines):
    rows = [[c.strip() for c in line.strip('|').split('|')] for line in lines]
    widths = {
      'Method|2': [97, 335], 'Fault|5': [125,76,69,92,70],
      'Queue|5': [96,84,92,72,88], 'Method|7':[85,65,59,60,52,55,56],
      'Policy|5':[124,72,72,85,79], 'Recovery|6':[98,61,68,59,87,59],
      'Queue and fault|4':[92,80,83,177],
    }[f'{rows[0][0]}|{len(rows[0])}']
    values = [[Paragraph(markup(v),headcell if n == 0 else cell) for v in row] for n,row in enumerate(rows)]
    t = Table(values,colWidths=[w * WIDTH / sum(widths) for w in widths])
    t.setStyle(TableStyle([
      ('VALIGN',(0,0),(-1,-1),'MIDDLE'),('TOPPADDING',(0,0),(-1,-1),3),
      ('BOTTOMPADDING',(0,0),(-1,-1),3),('LEFTPADDING',(0,0),(-1,-1),3),
      ('RIGHTPADDING',(0,0),(-1,-1),3),('LINEABOVE',(0,0),(-1,0),.9,colors.black),
      ('LINEBELOW',(0,0),(-1,0),.45,colors.black),('LINEBELOW',(0,-1),(-1,-1),.8,colors.black)]))
    return t

def build():
    path = OUT / 'CSE291A_Final_Report.pdf'
    pdf = Canvas(str(path), pagesize=(612,792), invariant=1)
    pdf.setTitle('Selective Recovery in a PostgreSQL Agent Workflow')
    pdf.setAuthor('Hongyi Ding, Yang Zeng, Beijie Cheng')
    layout = []
    for page, content in enumerate((HERE/'paper.md').read_text().split('\n---\n'),1):
        y = 724
        def add(obj,space):
            nonlocal y
            w,h = obj.wrap(WIDTH,740)
            obj.drawOn(pdf,(612-w)/2,y-h)
            y -= h+space
        for group in content.strip().split('\n\n'):
            if group.startswith('# '):
                pdf.setLineWidth(2.3)
                pdf.line(LEFT,y,612-LEFT,y)
                y -= 11
                add(Paragraph(markup(group[2:]),title),10)
                pdf.setLineWidth(.8)
                pdf.line(LEFT,y,612-LEFT,y)
                y -= 15
            elif group.startswith('Hongyi '):
                add(Paragraph(group.replace('   ·   ',' &nbsp;&nbsp;&nbsp;&nbsp; '),author),1)
            elif group.startswith('University of '):
                add(Paragraph(group,affiliation),18)
            elif group.startswith('## '):
                add(Paragraph(markup(group[3:]),heading),8)
            elif group.startswith('|'):
                add(tabulate(group.splitlines()),9)
            elif group.startswith('!['):
                target = re.fullmatch(r'!\[.*?\]\((.*?)\)',group)[1]
                if target == 'trace':
                    pdf.saveState()
                    scale = WIDTH/504
                    pdf.translate(LEFT-54*scale,y)
                    pdf.scale(scale,scale)
                    draw(SimpleNamespace(c=pdf,y=0),json.loads((HERE/'trace.json').read_text()))
                    pdf.restoreState()
                    y -= scale*167+5
                else:
                    im = Image(str(HERE/target))
                    w = WIDTH if target.endswith('overview.png') else WIDTH-12
                    im.drawWidth,im.drawHeight=w,w*im.imageHeight/im.imageWidth
                    add(im,5)
            elif group == '@references':
                for ref in json.loads((HERE/'REFERENCES.json').read_text()):
                    s = f"[{ref['number']}] {escape(ref['authors'])} <link href=\"{escape(ref['source'])}\">{escape(ref['title'])}</link>"
                    add(Paragraph(s,body),8)
            else:
                is_cap = group.startswith(('Figure ','Table ')) and re.match(r'^(Figure|Table) \d+[ab]?\.',group)
                add(Paragraph(markup(group),caption if is_cap else body),5 if is_cap else 7)
        layout.append(round(y,1))
        if page == 1:
            pdf.setFont('Times-Roman',8)
            pdf.drawString(LEFT,43,'CSE 291A: Systems for LLMs and AI Agents. Phase 2 final report.')
        else:
            pdf.setFont('Times-Roman',10)
            pdf.drawCentredString(306,42,str(page))
        pdf.showPage()
    print('Body bottom coordinates (points):',layout)
    if min(layout)<53 or len(layout)!=7:
        raise ValueError('Report overflow or unexpected page count')
    pdf.save()
    (OUT/'REPORT_LAYOUT.json').write_text(json.dumps(dict(body_pages=6,reference_pages=1,body_font='Times-Roman',body_size=10,body_leading=body.leading,text_width=WIDTH,bottoms=layout),indent=2)+'\n')

if __name__ == '__main__':
    build()
