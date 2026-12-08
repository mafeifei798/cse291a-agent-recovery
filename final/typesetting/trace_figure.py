"""Figure 2. Recorded dependencies and database outcome for one recovery."""
from reportlab.lib.colors import HexColor

WIDTH = 406
HEIGHT = 165
INK = '#182E38'
MUTED = '#435964'
RUST = '#994524'
TEAL = '#076561'
WHITE = '#FFFFFF'


def draw(canvas, trace):
    """Draw at the caller's origin, with figure coordinates measured downwards."""
    nodes = trace['nodes']
    old_sessions = nodes['old_state']['payload']['eligible_sessions']
    fresh_sessions = nodes['fresh_state']['payload']['eligible_sessions']
    omitted, = set(fresh_sessions) - set(old_sessions)
    ddl = nodes['new_plan']['payload']['target_session_id'].removeprefix('session_')
    root = nodes['fresh_diag']['payload']['blocker_session_id'].removeprefix('session_')
    result = nodes['result']

    def label(x, y, value, size, font='Helvetica', color=INK, right=False):
        canvas.setFillColor(HexColor(color))
        canvas.setFont(font, size)
        draw_text = canvas.drawRightString if right else canvas.drawString
        draw_text(x, -y, value)

    def line(points, color, width=0.8):
        path = canvas.beginPath()
        path.moveTo(points[0][0], -points[0][1])
        for x, y in points[1:]:
            path.lineTo(x, -y)
        canvas.setStrokeColor(HexColor(color))
        canvas.setLineWidth(width)
        canvas.drawPath(path)

    def fill_polygon(points, color):
        path = canvas.beginPath()
        path.moveTo(points[0][0], -points[0][1])
        for x, y in points[1:]:
            path.lineTo(x, -y)
        path.close()
        canvas.setFillColor(HexColor(color))
        canvas.drawPath(path, fill=1, stroke=0)

    def arrow(x1, x2, y, color):
        line([(x1, y), (x2 - 2, y)], color)
        fill_polygon([(x2, y), (x2 - 4, y - 2.2), (x2 - 4, y + 2.2)], color)

    def lane(y, title, tag, color, bg, inputs, stages):
        canvas.setFillColor(HexColor(bg))
        canvas.roundRect(0, -y-61, WIDTH, 61, 4, fill=1, stroke=0)
        canvas.setFillColor(HexColor(color))
        canvas.roundRect(0, -y-16, WIDTH, 16, 4, fill=1, stroke=0)
        canvas.rect(0, -y-16, WIDTH, 5, fill=1, stroke=0)
        label(9, y+11.5, title, 10, 'Helvetica-Bold', WHITE)
        label(WIDTH-9, y+11, tag, 7.6, 'Helvetica', WHITE, right=True)

        mid = y+38
        # Two independent reports are inputs to the same plan.
        for offset, (role, detail) in zip((24, 45), inputs):
            dy = y+offset
            label(9, dy+1, role, 8.1, 'Helvetica-Bold')
            label(9, dy+10, detail, 7.7, color=MUTED)
            line([(119, dy+3), (126, dy+3), (126, mid)], color)
        arrow(126, 143, mid, color)

        for idx, (x, (role, detail)) in enumerate(zip((148, 237, 319), stages)):
            label(x, mid-1.5, role, 9.1, 'Helvetica-Bold', color)
            label(x, mid+10, detail, 7.8, color=MUTED)
            if idx < 2:
                end = (231, 313)[idx]
                arrow(end-12, end, mid, color)

    canvas.saveState()
    lane(1, 'At the checkpoint', 'Protected queue   /   N fault', RUST, '#FAF1E9',
         [('Diagnosis', 'Injected count: 200'), ('State', 'Eligible list omits ' + omitted.removeprefix('session_'))],
         [('Plan', 'Invalidated'), ('Approval', 'Invalidated'), ('Request', 'Never applied')])
    lane(69, 'After checking the saved State report', 'Conservative recovery', TEAL, '#EDF5F2',
         [('Diagnosis rerun', 'Same root: ' + root), ('State rebuilt', 'Adds eligible session ' + omitted.removeprefix('session_'))],
         [('New plan', 'Withdraw queued DDL'), ('Approval', 'Fresh review'), ('Request', 'Roll back ' + ddl)])
    line([(361, 124), (361, 138)], TEAL)
    fill_polygon([(361, 140), (358.8, 136), (363.2, 136)], TEAL)

    canvas.setFillColor(HexColor(INK))
    canvas.roundRect(0, -HEIGHT, WIDTH, 25, 4, fill=1, stroke=0)
    # The tick distinguishes the observed database outcome from the agent requests.
    canvas.setStrokeColor(HexColor('#A6E8CD'))
    canvas.setLineWidth(1)
    canvas.circle(14, -152.5, 6, fill=0, stroke=1)
    line([(11.2, 152.5), (13.3, 154.5), (17, 150)], '#A6E8CD', 1)
    label(26, 155.8, 'Guard applied the rollback', 9, 'Helvetica-Bold', WHITE)
    arrow(153, 174, 152.4, '#A6E8CD')
    label(182, 155.8, 'Customer ' + result['business']['status'], 9.4, 'Helvetica-Bold', WHITE)
    label(WIDTH-9, 155.4, f"{result['actions']} action  /  {result['duplicate_effects']} duplicates",
          7.9, color='#E4F0F1', right=True)
    canvas.restoreState()
