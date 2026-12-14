"""Prepare Streamlit PWA assets and HTML at build time."""

from pathlib import Path
import json
import streamlit
from PIL import Image, ImageOps, ImageDraw

ROOT = Path(__file__).resolve().parent
STATIC = ROOT / ".streamlit" / "static"
STATIC.mkdir(parents=True, exist_ok=True)

# Find an existing image for the application icon.
IMAGE_CANDIDATES = [
    "лого.jpg",
    "беграуд.jpg",
    "logo.jpg",
    "background.jpg",
]

logo = next(
    (
        ROOT / name
        for name in IMAGE_CANDIDATES
        if (ROOT / name).is_file()
    ),
    None,
)


def create_icon(size):
    if logo:
        try:
            with Image.open(logo) as source:
                image = source.convert("RGB")
                image = ImageOps.fit(
                    image,
                    (size, size),
                    method=Image.Resampling.LANCZOS,
                    centering=(0.5, 0.5),
                )
                return image
        except Exception as exc:
            print(f"PWA: Could not use image: {exc}")

    # Fallback icon if no suitable image exists.
    image = Image.new("RGB", (size, size), "#111111")
    draw = ImageDraw.Draw(image)

    margin = int(size * 0.08)
    draw.rounded_rectangle(
        (margin, margin, size - margin, size - margin),
        radius=int(size * 0.18),
        outline="#D6B765",
        width=max(3, size // 35),
    )

    draw.text(
        (size // 2, size // 2),
        "DA",
        fill="#D6B765",
        anchor="mm",
        stroke_width=0,
    )

    return image


# Generate PWA icons.
for size in (192, 512):
    icon = create_icon(size)
    icon.save(STATIC / f"academy-{size}.png", format="PNG")


# Create the web app manifest.
manifest = {
    "id": "/",
    "name": "Dyulgerov Academy",
    "short_name": "Academy.Manager",
    "description": "Dyulgerov Academy management",
    "lang": "bg",
    "start_url": "/",
    "scope": "/",
    "display": "standalone",
    "background_color": "#111111",
    "theme_color": "#111111",
    "icons": [
        {
            "src": f"/app/static/academy-{size}.png",
            "sizes": f"{size}x{size}",
            "type": "image/png",
            "purpose": "any",
        }
        for size in (192, 512)
    ],
}

(STATIC / "manifest.webmanifest").write_text(
    json.dumps(manifest, ensure_ascii=False, indent=2),
    encoding="utf-8",
)


# Add manifest to Streamlit HTML.
index = (
    Path(streamlit.__file__).resolve().parent
    / "static"
    / "index.html"
)

html = index.read_text(encoding="utf-8")

marker = "<!-- academy-pwa-v1 -->"

if marker not in html:
    if "</head>" not in html:
        raise RuntimeError(
            "Streamlit index.html structure has changed."
        )

    pwa_html = (
        marker
        + '<link rel="manifest" '
        + 'href="/app/static/manifest.webmanifest" />'
        + '<meta name="theme-color" content="#111111" />'
        + '<link rel="apple-touch-icon" '
        + 'href="/app/static/academy-192.png" />'
    )

    html = html.replace(
        "</head>",
        pwa_html + "</head>",
        1,
    )

    index.write_text(html, encoding="utf-8")

print("Academy PWA setup completed successfully.")
print(f"PWA icon source: {logo.name if logo else 'fallback icon'}")
