"""Prepare Streamlit's served HTML and PWA assets at build time."""
from pathlib import Path
import json
import streamlit
from PIL import Image, ImageOps

root = Path(__file__).resolve().parent
static = root / '.streamlit' / 'static'
static.mkdir(parents=True, exist_ok=True)
logo = root / 'лого.jpg'
if not logo.is_file():
    raise SystemExit('PWA setup: missing лого.jpg in repository root. Keep the existing logo file.')
for size in (192, 512):
    im = Image.open(logo).convert('RGB')
    im = ImageOps.pad(im, (size,size),color='#111111',method=Image.Resampling.LANCZOS)
    im.save(static / f'academy-{size}.png')
manifest = {
    'id':'/', 'name':'Dyulgerov Academy', 'short_name':'Academy.Manager',
    'description':'Dyulgerov Academy management', 'lang':'bg',
    'start_url':'/', 'scope':'/', 'display':'standalone',
    'background_color':'#111111', 'theme_color':'#111111',
    'icons':[{'src':f'/app/static/academy-{s}.png','sizes':f'{s}x{s}','type':'image/png','purpose':'any'} for s in (192,512)]
}
(static / 'manifest.webmanifest').write_text(json.dumps(manifest,ensure_ascii=False,indent=2),encoding='utf-8')
index = Path(streamlit.__file__).resolve().parent / 'static' / 'index.html'
html = index.read_text(encoding='utf-8')
marker = '<!-- academy-pwa-v1 -->'
if marker not in html:
    assert '</head>' in html, 'Streamlit index.html layout changed'
    html = html.replace('</head>', marker + '<link rel="manifest" href="/app/static/manifest.webmanifest" />' + '<meta name="theme-color" content="#111111" />' + '<link rel="apple-touch-icon" href="/app/static/academy-192.png" />' + '</head>', 1)
    index.write_text(html,encoding='utf-8')
print('Academy PWA assets and manifest link installed')
