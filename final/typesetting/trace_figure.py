"""Exploded view of the recorded queue and the request removed by recovery."""
from reportlab.lib.colors import HexColor

WIDTH, HEIGHT = 406, 161
INK = '#1D3540'
SECONDARY = '#425A62'
RED = '#A44325'
PAPER = '#FFFFFF'


def draw(c, trace):
    nodes = trace['nodes']
    diag = nodes['fresh_diag']['payload']
    ddl = nodes['new_plan']['payload']['target_session_id']
    saved = set(nodes['old_state']['payload']['eligible_sessions'])
    checked = set(nodes['fresh_state']['payload']['eligible_sessions'])
    decoy, = checked - saved
    assert saved == {ddl} and nodes['receipt']['target'] == ddl
    assert nodes['receipt']['status'] == 'applied'
    assert diag['blocker_session_id'] in nodes['result']['protected_rows']
    assert nodes['result']['business']['status'] == 'committed'

    def line(points, color=INK, width=.8, dash=(), fill=None):
        p = c.beginPath()
        p.moveTo(points[0][0], -points[0][1])
        for x, y in points[1:]:
            p.lineTo(x, -y)
        if fill:
            p.close()
            c.setFillColor(HexColor(fill))
        c.setStrokeColor(HexColor(color))
        c.setLineWidth(width)
        c.setDash(dash)
        c.drawPath(p, stroke=1, fill=bool(fill))
        c.setDash()

    def label(x, y, value, font='Helvetica', size=9, color=INK, align='center'):
        c.setFont(font, size)
        c.setFillColor(HexColor(color))
        method = {'center': c.drawCentredString, 'left': c.drawString, 'right': c.drawRightString}
        method[align](x, -y, value)

    def slab(x, y, palette, pictogram):
        left, back, right, front = (x-46, y), (x, y-18), (x+46, y), (x, y+18)
        bottom = lambda pt: (pt[0], pt[1]+7)
        top, near, side, edge = palette
        line([left, front, bottom(front), bottom(left)], edge, .75, fill=near)
        line([front, right, bottom(right), bottom(front)], edge, .75, fill=side)
        line([left, back, right, front], edge, .8, fill=top)

        # Draw the glyph in the plane of the tile. It stays vector at print size.
        c.saveState()
        c.transform(1.05, -.35, .90, .43, x, -y)
        c.setStrokeColor(HexColor(edge))
        c.setFillColor(HexColor(PAPER))
        c.setLineWidth(1.35)
        if pictogram == 'lock':
            arch = c.beginPath()
            arch.moveTo(-7, 1)
            arch.lineTo(-7, 5)
            arch.curveTo(-7, 15, 7, 15, 7, 5)
            arch.lineTo(7, 1)
            c.drawPath(arch)
            c.roundRect(-11, -9, 22, 13, 1.8, stroke=1, fill=1)
            c.setFillColor(HexColor(edge))
            c.circle(0, -1.5, 1.6, stroke=0, fill=1)
            c.line(0, -2, 0, -5)
        elif pictogram == 'schema':
            c.rect(-13, -8, 23, 18, stroke=1, fill=1)
            c.line(-13, 4, 10, 4)
            c.line(-5, 4, -5, -8)
            c.line(-13, -2, 10, -2)
            c.circle(11, -7, 6, stroke=1, fill=1)
            c.line(11, -10.3, 11, -3.7)
            c.line(7.7, -7, 14.3, -7)
        else:
            c.rect(-12, -9, 23, 18, stroke=1, fill=1)
            c.line(-8, 4, 5, 4)
            c.line(-8, 0, 4, 0)
            c.line(-8, -4, 0, -4)
            c.circle(10, -7, 6, stroke=1, fill=1)
            tick = c.beginPath()
            tick.moveTo(6.8, -7)
            tick.lineTo(9, -9.3)
            tick.lineTo(13.2, -4.6)
            c.drawPath(tick)
        c.restoreState()

    c.saveState()
    c.setLineJoin(1)
    c.setLineCap(1)
    centers = (54, 203, 352)
    y = 77
    # Ghost footprint and dotted projection guides identify the extracted item.
    outline = [(157, y), (203, y-18), (249, y), (203, y+18), (157, y)]
    line(outline, '#A58D80', .85, (2.5, 2.7))
    for x in (157,249):
        line([(x, 47), (x, y-3)], '#BB9B89', .65, (1.3, 2.5))
    for a, b in [(101, 154), (251, 303)]:
        line([(a, y), (b, y)], INK, 1)
        line([(b-4, y-2.5), (b, y), (b-4, y+2.5)], INK, .95)
        label((a+b)/2, y-5, 'blocks', 'Times-Italic', 9.2)
    slab(centers[0], y, ('#DFE8ED','#BBCBD4','#A2B9C6','#375666'), 'lock')
    slab(centers[2], y, ('#D7EEE6','#9DCBBC','#88BAAA','#205F55'), 'read')
    slab(centers[1], 35, ('#F9DFCA','#EEB184','#D59569','#8F492B'), 'schema')

    # The direction of the motion matches the executed rollback.
    line([(203, 82), (203, 63)], RED, 1.7)
    line([(199.5, 67.5), (203, 62), (206.5, 67.5)], RED, 1.7)
    label(203, 10, 'Rollback', 'Times-BoldItalic', 11.5, RED)

    for x, role, session in zip(centers, ('Protected root', 'Queued schema change', 'Customer read'),
                                (diag['blocker_session_id'], ddl, diag['waiter_session_id'])):
        label(x, 116, role, 'Times-Bold', 10.8)
        label(x, 128, session.removeprefix('session_'), 'Courier', 8.8, SECONDARY)

    line([(6, 138), (400, 138)], '#C0CBCD', .55)
    short = lambda sid: sid.removeprefix('session_')
    label(6, 153, 'State recheck', 'Helvetica-Bold', 9, align='left')
    label(73, 153, 'Saved', 'Times-Italic', 9.6, SECONDARY, 'left')
    label(101, 153, '{' + short(ddl) + '}', 'Courier', 9.4, align='left')
    line([(151, 150), (173, 150)])
    line([(169.5, 148), (173, 150), (169.5, 152)])
    label(182, 153, 'Rebuilt', 'Times-Italic', 9.6, SECONDARY, 'left')
    label(215, 153, '{' + short(ddl) + ', ' + short(decoy) + '}', 'Courier', 9.4, align='left')
    c.restoreState()
