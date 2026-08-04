"""
Builds testing/test-run-screenshots.pdf from the redacted screenshots in
testing/redacted/. Not run automatically - invoked manually when new
screenshots are added. Local machine username is redacted out of the
terminal screenshots before this script ever sees them (see the
redaction step in chat history / git log for how those PNGs were produced).
"""
import os
from reportlab.lib.pagesizes import letter
from reportlab.lib.units import inch
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.platypus import (
    SimpleDocTemplate, Paragraph, Spacer, Image as RLImage, PageBreak, KeepTogether
)
from reportlab.lib import colors
from PIL import Image as PILImage

HERE = os.path.dirname(os.path.abspath(__file__))
REDACTED_DIR = os.path.join(HERE, "redacted")
OUTPUT_PATH = os.path.join(HERE, "test-run-screenshots.pdf")

# (filename in redacted/, heading, description)
ENTRIES = [
    (
        "Screen Shot 2026-08-03 at 7.12.33 PM.png",
        "1. Conversion-Rate Glue Job — Succeeded",
        "AWS Glue console showing the rag-restaurant-foot-traffic-conversion-rate "
        "job (FootTrafficConversionJob.scala) completing successfully in 1m 8s on "
        "2 DPUs, G.1X workers, Glue 4.0.",
    ),
    (
        "Screen Shot 2026-08-03 at 7.12.42 PM.png",
        "2. Holiday-Anomaly Glue Job — Succeeded",
        "AWS Glue console showing the rag-restaurant-foot-traffic-holiday-anomaly "
        "job (HolidayAnomalyDetectionJob.scala) completing successfully in 57s on "
        "2 DPUs, G.1X workers, Glue 4.0 — confirming the ambiguous 'region' column "
        "fix resolved the earlier AnalysisException.",
    ),
    (
        "Screen Shot 2026-08-03 at 7.13.18 PM.png",
        "3. Athena Query Editor — Tables Verified",
        "Amazon Athena query editor confirming the Glue Data Catalog crawler "
        "produced two separate tables, conversion_rate and holiday_anomalies "
        "(both partitioned), rather than merging them into one — and a manual "
        "SQL query against holiday_anomalies returning the flagged anomaly rows "
        "ordered by |z_score|.",
    ),
    (
        "Screen Shot 2026-08-03 at 7.14.29 PM.png",
        "4. Natural-Language Query — Store Status Rollup (1/2)",
        "ai_integration/athena_nl_query.py answering \"Give me a one-line status "
        "for every store: any conversion or holiday issues?\" — Bedrock generated "
        "a multi-CTE SQL query joining per-store conversion-issue and "
        "holiday-anomaly counts, which ran successfully in Athena. Continued in "
        "the next screenshot.",
    ),
    (
        "Screen Shot 2026-08-03 at 7.14.35 PM.png",
        "5. Natural-Language Query — Store Status Rollup (2/2)",
        "Continuation of the previous screenshot: full query results plus "
        "Bedrock's plain-English rollup, correctly identifying S007 (Downtown "
        "Understaffed) and S001 (Downtown Flagship) as the stores needing the "
        "most attention, combining both conversion and holiday signals.",
    ),
    (
        "Screen Shot 2026-08-03 at 7.15.57 PM.png",
        "6. Natural-Language Query — Local-Event Spike Detection",
        "ai_integration/athena_nl_query.py answering \"Did any store see an "
        "unexpected local-event traffic spike?\" — correctly surfaces S002 "
        "(Downtown Plaza)'s Local Street Festival spike (+227% dinner, +224% "
        "lunch vs. baseline), the scenario deliberately seeded in "
        "generate_sample_data.py.",
    ),
    (
        "Screen Shot 2026-08-03 at 7.22.33 PM.png",
        "7. Off-Topic Guardrail Test",
        "ai_integration/athena_nl_query.py correctly refusing an out-of-scope "
        "question (\"what is the capital of kansas?\") instead of answering from "
        "the model's general knowledge — verifying the NOT_APPLICABLE guardrail "
        "added after this behavior was flagged during testing.",
    ),
]

PAGE_W, PAGE_H = letter
MARGIN = 0.6 * inch
MAX_IMG_W = PAGE_W - 2 * MARGIN
MAX_IMG_H = 6.6 * inch


def scaled_image(path, max_w, max_h):
    with PILImage.open(path) as im:
        w, h = im.size
    ratio = min(max_w / w, max_h / h, 1.0) if (w > max_w or h > max_h) else min(max_w / w, 1.0)
    # Scale to fit width, then cap height if still too tall.
    scale_w = max_w / w
    draw_w, draw_h = w * scale_w, h * scale_w
    if draw_h > max_h:
        scale_h = max_h / h
        draw_w, draw_h = w * scale_h, h * scale_h
    return RLImage(path, width=draw_w, height=draw_h)


def build():
    styles = getSampleStyleSheet()
    title_style = ParagraphStyle(
        "TitleCustom", parent=styles["Title"], fontSize=20, spaceAfter=6
    )
    subtitle_style = ParagraphStyle(
        "Subtitle", parent=styles["Normal"], fontSize=11, textColor=colors.grey,
        spaceAfter=4,
    )
    heading_style = ParagraphStyle(
        "Heading", parent=styles["Heading2"], fontSize=13, spaceBefore=4, spaceAfter=6,
        textColor=colors.HexColor("#1a1a1a"),
    )
    body_style = ParagraphStyle(
        "Body", parent=styles["Normal"], fontSize=10, leading=14, spaceAfter=10,
    )
    note_style = ParagraphStyle(
        "Note", parent=styles["Normal"], fontSize=9, leading=12,
        textColor=colors.grey,
    )

    doc = SimpleDocTemplate(
        OUTPUT_PATH, pagesize=letter,
        leftMargin=MARGIN, rightMargin=MARGIN, topMargin=MARGIN, bottomMargin=MARGIN,
    )

    story = []
    story.append(Paragraph("Foot-Traffic Analytics Pipeline — Test Run Evidence", title_style))
    story.append(Paragraph(
        "AWS Glue (Scala) + Athena + Amazon Bedrock, deployed and exercised end-to-end "
        "in a real AWS account. Screenshots ordered by capture time (August 3, 2026, "
        "7:12–7:22 PM).", subtitle_style
    ))
    story.append(Spacer(1, 4))
    story.append(Paragraph(
        "Local machine username has been redacted from all terminal screenshots.",
        note_style
    ))
    story.append(Spacer(1, 18))

    for i, (fname, heading, desc) in enumerate(ENTRIES):
        path = os.path.join(REDACTED_DIR, fname)
        img = scaled_image(path, MAX_IMG_W, MAX_IMG_H)
        block = [
            Paragraph(heading, heading_style),
            Paragraph(desc, body_style),
            img,
        ]
        story.append(KeepTogether(block))
        if i < len(ENTRIES) - 1:
            story.append(PageBreak())

    doc.build(story)
    print(f"Wrote {OUTPUT_PATH}")


if __name__ == "__main__":
    build()
