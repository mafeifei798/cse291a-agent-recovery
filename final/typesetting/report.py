"""Typeset the CSE 291A final report in the course's seven-inch two-column block."""
from pathlib import Path
from xml.sax.saxutils import escape, quoteattr
import json
import re

from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER, TA_JUSTIFY, TA_RIGHT
from reportlab.lib.styles import ParagraphStyle
from reportlab.pdfgen.canvas import Canvas
from reportlab.platypus import Paragraph, Table, TableStyle, Image

from trace_figure import WIDTH as TRACE_W, HEIGHT as TRACE_H, draw

HERE = Path(__file__).resolve().parent
OUT = HERE.parent / 'rebuilt_report' if HERE.name == 'typesetting' else HERE
OUT.mkdir(exist_ok=True)
LEFT, WIDTH, GAP = 54, 504, 20
COL = (WIDTH - GAP) / 2
TOP, BOTTOM = 720, 72


def style(name, font='Times-Roman', size=10, leading=12, **kw):
    return ParagraphStyle(name, fontName=font, fontSize=size, leading=leading, **kw)


body = style('body', alignment=TA_JUSTIFY)
caption = style('caption', size=9.5, leading=11.5)
heading = style('heading', 'Times-Bold', 13, 16)
title = style('title', 'Times-Bold', 20, 23, alignment=TA_CENTER)
center = style('center', alignment=TA_CENTER)
cell = style('cell', size=9.5, leading=11)
numeric = style('numeric', size=9.5, leading=11, alignment=TA_RIGHT)
header = style('header', 'Times-Bold', 9.5, 11)
rheader = style('rheader', 'Times-Bold', 9.5, 11, alignment=TA_RIGHT)
refs = style('refs', leftIndent=20, firstLineIndent=-20)

TABLES = {
    'Method|2': (0.35, 0.65),
    'Fault|5': (.28,.18,.18,.19,.17),
    'Queue|5': (.20,.18,.22,.18,.22),
    'Method|7': (.20,.12,.15,.14,.12,.12,.15),
    'Policy|5': (.34,.14,.14,.19,.19),
    'Recovery|6': (.18,.15,.15,.18,.16,.18),
    'Queue and fault|4': (.21,.19,.18,.42),
}


def markup(s):
    return re.sub(r'\*\*(.*?)\*\*', r'<b>\1</b>', escape(s))


def build():
    c = Canvas(str(OUT/'CSE291A_Final_Report.pdf'), pagesize=(612,792), invariant=1)
    c.setTitle('Selective Recovery in a PostgreSQL Agent Workflow')
    c.setAuthor('Hongyi Ding, Yang Zeng, Beijie Cheng')
    pages = [part.strip().split('\n\n') for part in (HERE/'paper.md').read_text().split('\n---\n')]
    layout = []

    def paragraph(value, fmt, x, top, w, gap=6, paint=True):
        para = Paragraph(value, fmt)
        _, h = para.wrap(w, 720)
        if paint:
            para.drawOn(c, x, top-h)
        return top-h-gap

    def item(value, x, y, width, paint=True):
        if value.startswith('|'):
            rows = [[s.strip() for s in r.strip('|').split('|')] for r in value.splitlines()]
            spec = TABLES[f'{rows[0][0]}|{len(rows[0])}']
            def format_cell(i,j):
                is_text = j == 0 or len(spec) == 2 or (rows[0][0]=='Recovery' and j == 1)
                return (header if is_text else rheader) if i == 0 else (cell if is_text else numeric)
            table = Table([[Paragraph(markup(s),format_cell(i,j)) for j,s in enumerate(row)]
                           for i,row in enumerate(rows)], colWidths=[width*k for k in spec])
            table.setStyle(TableStyle([('VALIGN',(0,0),(-1,-1),'MIDDLE'),
               ('LEFTPADDING',(0,0),(-1,-1),3),('RIGHTPADDING',(0,0),(-1,-1),3),
               ('TOPPADDING',(0,0),(-1,-1),3.5),('BOTTOMPADDING',(0,0),(-1,-1),3.5),
               ('LINEABOVE',(0,0),(-1,0),.8,colors.black),
               ('LINEBELOW',(0,0),(-1,0),.4,colors.black),
               ('LINEBELOW',(0,-1),(-1,-1),.8,colors.black)]))
            _,h = table.wrap(width,720)
            if paint:
                table.drawOn(c,x,y-h)
            return y-h-11
        if value.startswith('!['):
            target = re.search(r'\((.*?)\)$', value)[1]
            if target == 'plan-outcomes':
                # One bar per terminal outcome; all three use the same baseline and scale.
                h=88
                if paint:
                    c.saveState()
                    label_x=x+12
                    bar_x=x+210
                    scale=(width-270)/32
                    c.setFillColor(colors.HexColor('#263c45'))
                    c.setFont('Times-Bold',10)
                    c.drawString(label_x,y-10,'Outcome after the first wrong plan')
                    c.drawRightString(x+width-9,y-10,'Branches')
                    outcomes=[('Revised plan, customer completed',29,'#27776b'),
                              ('Guard rejected no-op, customer waited',30,'#94502d'),
                              ('Stopped at review, customer waited',2,'#62717b')]
                    for i,(label,value,color) in enumerate(outcomes):
                        base=y-31-i*22
                        c.setFillColor(colors.HexColor('#20313a'))
                        c.setFont('Times-Roman',10)
                        c.drawString(label_x,base,label)
                        c.setFillColor(colors.HexColor(color))
                        c.rect(bar_x,base+.2,value*scale,6,stroke=0,fill=1)
                        c.setFillColor(colors.HexColor('#20313a'))
                        c.drawRightString(x+width-9,base,str(value))
                    c.restoreState()
            elif target == 'trace':
                w = min(width, 440)
                h = TRACE_H * w/TRACE_W
                if paint:
                    c.saveState()
                    c.translate(x+(width-w)/2,y)
                    c.scale(w/TRACE_W,w/TRACE_W)
                    draw(c,json.loads((HERE/'trace.json').read_text()))
                    c.restoreState()
            else:
                img=Image(str(HERE/target))
                w=min(width, 410 if 'overview' in target else 420)
                h=w*img.imageHeight/img.imageWidth
                if paint:
                    img.drawWidth,img.drawHeight=w,h
                    img.drawOn(c,x+(width-w)/2,y-h)
            return y-h-4
        match=re.match(r'(Table|Figure) (\d+)\. (.*)',value,flags=re.S)
        if match:
            kind,n,cap=match.groups()
            return paragraph(f'<b>{kind} {n}.</b> '+markup(cap),caption,x,y,width,
                             gap=5 if kind=='Table' else 10,paint=paint)
        if value.startswith('## '):
            return paragraph(re.sub(r'^(\d+)\s+',r'\1&nbsp;&nbsp; ',markup(value[3:])),heading,x,y,width,8,paint)
        return paragraph(markup(value),body,x,y,width,6,paint)

    def stack(items,x,y,w,paint=True):
        for value in items:
            y=item(value,x,y,w,paint)
        return y

    def cols(items,y,split=None):
        if split is None:
            # Flow paragraphs across the gutter just as in a two-column paper.
            # Search legal line breaks, leaving at least two lines on either side.
            paras = [Paragraph(markup(v), body) for v in items]
            def height(seq):
                return sum(p.wrap(COL,720)[1]+6 for p in seq)
            candidates = [(paras[:i], paras[i:]) for i in range(1,len(paras))]
            for i,p in enumerate(paras):
                lines = round(p.wrap(COL,720)[1]/body.leading)
                for n in range(2,lines-1):
                    parts=p.split(COL,n*body.leading)
                    if len(parts)==2:
                        candidates.append((paras[:i]+parts[:1],parts[1:]+paras[i+1:]))
            left,right=min(candidates,key=lambda pair: abs(height(pair[0])-height(pair[1])))
            def column(seq,x):
                top=y
                for p in seq:
                    _,h=p.wrap(COL,720)
                    p.drawOn(c,x,top-h)
                    top-=h+6
                return top
            return min(column(left,LEFT),column(right,LEFT+COL+GAP))-4
        return min(stack(items[:split],LEFT,y,COL),stack(items[split:],LEFT+COL+GAP,y,COL))-4

    for page,g in enumerate(pages,1):
        y=TOP
        if page==1:
            c.setLineWidth(2)
            c.line(LEFT,y-1,LEFT+WIDTH,y-1)
            y=paragraph(markup(g[0][2:]),title,LEFT,y-9,WIDTH,8)
            c.setLineWidth(.6)
            c.line(LEFT,y,LEFT+WIDTH,y)
            y=paragraph('<b>'+g[1].replace('   ·   ','&nbsp;&nbsp;&nbsp;&nbsp;')+'</b>',center,LEFT,y-10,WIDTH,1)
            affiliation, repo = g[2].splitlines()
            label, uri = re.fullmatch(r'\[([^\]]+)\]\((https://github\.com/[^)]+)\)',repo).groups()
            y=paragraph(escape(affiliation),center,LEFT,y,WIDTH,1)
            y=paragraph('Code and data: <link color="#254c62" href='+quoteattr(uri)+'>'+escape(label)+'</link>',
                        center,LEFT,y,WIDTH,9)
            y=paragraph('<b>Abstract</b>',center,LEFT,y,WIDTH,4)
            y=paragraph(markup(g[3].removeprefix('**Abstract.** ')),body,LEFT+30,y,WIDTH-60,11)
            y=item(g[4],LEFT,y,WIDTH)
            y=cols([g[i] for i in (5,6,9)],y)
            y=stack(g[7:9],LEFT,y,WIDTH)
        elif page==2:
            y=item(g[0],LEFT,y,WIDTH)
            y=cols([g[i] for i in (1,2,3,6,7,8)],y,3)
            y=stack(g[4:6],LEFT,y,WIDTH)
        elif page==3:
            y=item(g[0],LEFT,y,WIDTH)
            y=stack(g[1:3],LEFT,y,WIDTH)
            y=stack(g[4:6],LEFT,y,WIDTH)
            y=cols([g[3],g[10]],y)
            y=stack(g[6:8],LEFT,y,WIDTH)
            y=cols([g[8],g[9]],y)
        elif page==4:
            y=item(g[0],LEFT,y,WIDTH)
            y=stack(g[2:4],LEFT,y,WIDTH)
            y=cols([g[1],*g[4:9]],y)
            y=stack(g[10:12],LEFT,y,WIDTH)
            y=cols([g[9]],y)
        elif page==5:
            y=item(g[0],LEFT,y,WIDTH)
            y=stack(g[2:4],LEFT,y,WIDTH)
            y=cols([g[1],g[4],g[5],g[6]],y)
            y=stack(g[7:9],LEFT,y,WIDTH)
            y=cols([g[9],g[10]],y)
        elif page==6:
            y=item(g[0],LEFT,y,WIDTH)
            y=cols(g[1:4],y)
            y=item(g[4],LEFT,y-5,WIDTH)
            y=cols(g[5:],y)
        else:
            y=item(g[0],LEFT,y,WIDTH)
            entries=json.loads((HERE/'REFERENCES.json').read_text())
            def ref_column(items,x):
                top=y
                for ref in items:
                    value=f'[{ref["number"]}]&nbsp; {escape(ref["authors"])} <link href={quoteattr(ref["source"])}>{escape(ref["title"])}</link>'
                    top=paragraph(value,refs,x,top,COL,6)
                return top
            y=min(ref_column(entries[:7],LEFT),ref_column(entries[7:],LEFT+COL+GAP))
        c.setFont('Times-Roman',9)
        c.drawCentredString(306,76,str(page))
        layout.append(round(y,1))
        c.showPage()
    c.save()
    print('Bottom margins (pt):',layout)
    if len(layout)!=7 or min(layout)<BOTTOM-8:
        raise ValueError('Page count or body overflow')
    (OUT/'REPORT_LAYOUT.json').write_text(json.dumps(dict(body_pages=6,reference_pages=1,
        columns=2,body_font='Times-Roman',body_size=10,body_leading=12,block_width=504,
        block_height=648,bottoms=layout),indent=2)+'\n')


if __name__=='__main__':
    build()
