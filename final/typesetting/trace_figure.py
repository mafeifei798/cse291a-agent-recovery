"""A vector diagram of selected recorded parent links and the final effect."""
import math
from reportlab.lib import colors

STYLES = {
    'fault':('#fbebe7','#a84035'), 'invalid':('#fcf0d9','#9a641c'),
    'candidate':('#fbf7ed','#886e45'), 'neutral':('#f4f6f7','#576a74'),
    'fresh':('#eaf4f3','#296b69'), 'result':('#e1f0e7','#2d6c4e')
}

def draw(paper, trace):
    c=paper.c
    c.saveState()
    c.translate(54,paper.y)
    def pen(hexcolor):return colors.HexColor(hexcolor)
    def box(x,y,w,h,title,desc,style):
        bg,accent=STYLES[style]
        c.setFillColor(pen(bg));c.setStrokeColor(pen(accent));c.setLineWidth(.65)
        c.roundRect(x,-y-h,w,h,3,fill=1,stroke=1)
        c.setFillColor(pen(accent));c.setFont('Helvetica-Bold',8.9);c.drawString(x+5,-y-10,title)
        c.setFillColor(pen('#233943'));c.setFont('Helvetica',8.3);c.drawString(x+5,-y-20,desc)
    def arrow(points, effect=False):
        c.setLineWidth(.8);c.setStrokeColor(pen('#47636b'));c.setFillColor(pen('#47636b'))
        if effect:c.setDash([2,2],0)
        path=c.beginPath();path.moveTo(points[0][0],-points[0][1])
        for x,y in points[1:]:path.lineTo(x,-y)
        c.drawPath(path);c.setDash()
        (x0,y0),(x,y)=points[-2:];ang=math.atan2(y-y0,x-x0);p=c.beginPath();p.moveTo(x,-y)
        for a in (ang+.43,ang-.43):p.lineTo(x-4*math.cos(a),-y+4*math.sin(a))
        p.close();c.drawPath(p,fill=1,stroke=0)
    def heading(y,s):
        c.setFillColor(pen('#314651'));c.setFont('Helvetica-Bold',9.3);c.drawString(0,-y,s)
    ids=trace['logical_ids'];ddl=ids['ddl'].split('_')[-1];decoy=ids['decoy'].split('_')[-1]
    heading(10,'FROZEN CHECKPOINT')
    heading(89,'AFTER THE CURRENT-STATE CHECK')
    # The two reports feed the plan. The graphic omits extra recorded parent edges.
    for top in (16,95):
        mid=top+25
        arrow([(124,top+12),(134,top+12),(146,mid)])
        arrow([(124,top+39),(134,top+39),(146,mid)])
        arrow([(241,mid),(258,mid)])
        arrow([(354,mid),(371,mid)])
    box(0,16,124,24,'Diagnosis: count = 200','fault injected into report','fault')
    box(0,43,124,24,'State: reuse rejected','eligible decoy omitted','candidate')
    box(146,29,95,24,'Old plan','marked invalid','invalid')
    box(258,29,96,24,'Old approval','marked invalid','invalid')
    box(371,29,133,24,'Old executor request','prepared, never applied','neutral')
    box(0,95,124,24,'Fresh diagnosis','same blocking root','fresh')
    box(0,122,124,24,'State investigated again','adds decoy '+decoy,'fresh')
    box(146,108,95,24,'New plan','withdraw queued DDL','fresh')
    box(258,108,96,24,'Fresh approval','bound to new plan','fresh')
    box(371,108,133,24,'New executor request','rollback session '+ddl,'fresh')
    arrow([(438,132),(438,152),(388,152)],True)
    box(271,140,117,24,'Transaction guard','receipt: rollback applied','result')
    arrow([(271,152),(250,152)],True)
    box(140,140,110,24,'Business read','committed, one rollback','result')
    c.restoreState()
    paper.y -= 167
