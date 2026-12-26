"""
OCT Annotation Tool — Cloud version
Images: Google Drive folder
Annotations: per-annotator Google Sheets (auto-created in same Drive folder)
"""

import streamlit as st
import streamlit.components.v1 as components
import json
import io
import base64
import time
import threading
import ssl
import socket
from collections import Counter
from datetime import datetime
from google.oauth2.service_account import Credentials
from googleapiclient.discovery import build as gapi_build
from googleapiclient.http import MediaIoBaseDownload
from PIL import Image
import gspread

# ─── Config ──────────────────────────────────────────────────

st.set_page_config(page_title="OCT Annotation", layout="wide")

st.markdown(f"""
<style>
/* Sidebar width is driven by a CSS variable so it can be changed purely
   client-side (JS) without triggering a Streamlit rerun. Default 500px. */
:root {{ --sb-w: 500px; }}
/* Only while the sidebar is open, so collapsing still hides it fully
   (Streamlit >=1.5x marks it with data-collapsed; older ones with aria-expanded). */
[data-testid="stSidebar"]:not([data-collapsed="true"]):not([aria-expanded="false"]) {{
    min-width: var(--sb-w) !important;
    max-width: var(--sb-w) !important;
    width: var(--sb-w) !important;
}}
[data-testid="stSidebar"]:not([data-collapsed="true"]):not([aria-expanded="false"]) > div:first-child {{
    width: var(--sb-w) !important;
}}
/* Grip on the sidebar's right edge: drag it to change the width. The JS next to
   the width slider creates it and handles the drag. It covers Streamlit's own
   resize handle, which has no effect because of the !important widths above. */
#oct-sb-grip {{
    position: absolute; top: 0; right: -6px; width: 10px; height: 100%;
    z-index: 2147483647; cursor: col-resize; touch-action: none;
}}
#oct-sb-grip::before, #oct-sb-grip::after {{
    content: ""; position: absolute; left: 50%; transform: translateX(-50%);
    border-radius: 2px; background: #808495;
}}
#oct-sb-grip::before {{ top: 0; bottom: 0; width: 2px; opacity: 0; }}
#oct-sb-grip::after {{ top: calc(50% - 24px); height: 48px; width: 4px; opacity: 0.6; }}
#oct-sb-grip:hover::before, .oct-sb-dragging #oct-sb-grip::before,
#oct-sb-grip:hover::after, .oct-sb-dragging #oct-sb-grip::after {{ opacity: 1; }}
[data-testid="stSidebar"][data-collapsed="true"] #oct-sb-grip,
[data-testid="stSidebar"][aria-expanded="false"] #oct-sb-grip {{ display: none; }}
.oct-sb-dragging, .oct-sb-dragging * {{
    cursor: col-resize !important;
    -webkit-user-select: none !important; user-select: none !important;
}}
.oct-sb-dragging iframe {{ pointer-events: none !important; }}
/* Streamlit animates min/max-width for 300ms; without this the edge lags behind the pointer. */
.oct-sb-dragging [data-testid="stSidebar"] {{ transition: none !important; }}
.block-container {{ padding-top: 2.5rem; padding-bottom: 0rem; }}
h3 {{ margin-top: 0.2rem; margin-bottom: 0.1rem; font-size: 1.05rem; }}
hr {{ margin-top: 0.2rem !important; margin-bottom: 0.2rem !important; }}
[data-testid="stCheckbox"] {{ margin-bottom: -0.8rem; }}
/* Options of one category (see option_grid). The number of columns follows the
   panel width, so a label is never cut to "h..." when the image is made wider. */
[class*="st-key-optgrid_"] {{
    display: grid !important; gap: 0.4rem 0.6rem !important;
    grid-template-columns: repeat(auto-fill, minmax(min(var(--opt-w), 100%), 1fr));
}}
[class*="st-key-optgrid_short_"] {{ --opt-w: 90px; }}
[class*="st-key-optgrid_long_"] {{ --opt-w: 160px; }}
[class*="st-key-optgrid_"] > * {{ width: 100% !important; min-width: 0; }}
[class*="st-key-optgrid_"] > :first-child {{ grid-column: 1 / -1; }}  /* category name */
[class*="st-key-optgrid_"] [data-testid="stCheckbox"] {{ margin-bottom: 0; }}
/* In a very narrow panel, option and button texts wrap instead of being cut. */
[data-testid="stForm"] [data-testid="stMarkdownContainer"],
[data-testid="stForm"] [data-testid="stMarkdownContainer"] p {{
    white-space: normal; overflow: visible; overflow-wrap: anywhere;
}}
[data-testid="stRadio"] > div {{ margin-top: -0.5rem; }}
.fovea-block {{ background-color: #f0f4ff; border-radius: 8px; padding: 0.5rem 0.8rem; margin-bottom: 0.3rem; }}
.extrafovea-block {{ background-color: #fff8f0; border-radius: 8px; padding: 0.5rem 0.8rem; margin-bottom: 0.3rem; }}
/* === Mobile only === */
@media (min-width: 768px) {{
    .mobile-oct-image {{ display: none !important; }}
    /* Streamlit leaves 5rem on each side; the form needs that room next to a wide image. */
    .block-container {{ padding-left: 1.5rem; padding-right: 1.5rem; }}
}}
@media (max-width: 767px) {{
    #oct-sb-grip {{ display: none; }}
    .mobile-oct-image {{
        position: fixed !important;
        top: 3rem; left: 0; width: 100vw;
        z-index: 99999;
        background: #0e1117;
        box-shadow: 0 2px 8px rgba(0,0,0,0.5);
    }}
    .mobile-oct-image img {{
        width: 100%; max-height: 28vh;
        object-fit: contain; display: block;
    }}
    .mobile-oct-info {{
        color: #fafafa; font-size: 12px;
        text-align: center; padding: 2px 4px;
    }}
    .block-container {{ padding-top: calc(28vh + 5rem) !important; }}
    /* Sidebar fully covers screen when open on mobile */
    [data-testid="stSidebar"] {{
        z-index: 999999 !important;
    }}
    [data-testid="stSidebar"][aria-expanded="true"] {{
        position: fixed !important;
        top: 0; left: 0;
        width: 100vw !important;
        height: 100vh !important;
        min-width: 100vw !important;
        max-width: 100vw !important;
        background: #0e1117 !important;
    }}
}}
</style>
""", unsafe_allow_html=True)

SCOPES = [
    "https://www.googleapis.com/auth/drive",
    "https://www.googleapis.com/auth/spreadsheets",
]

# ─── Google API helpers ──────────────────────────────────────

@st.cache_resource
def get_credentials():
    info = st.secrets["gcp_service_account"]
    creds = Credentials.from_service_account_info(dict(info), scopes=SCOPES)
    return creds

# Drive の service はスレッドごとに作る（2026-12-26 BrokenPipeError 対策）。
# st.cache_resource で全セッション共有にすると、httplib2 の接続（スレッド非安全）を
# 複数のセッションが同時に使ったり、切れた接続を使い回したりして
# BrokenPipeError / ConnectionResetError で起動時に落ちることがあった。
_drive_local = threading.local()

def get_drive_service():
    svc = getattr(_drive_local, "service", None)
    if svc is None:
        svc = gapi_build("drive", "v3", credentials=get_credentials(), cache_discovery=False)
        _drive_local.service = svc
    return svc

def _reset_drive_service():
    _drive_local.service = None

_CONN_ERRORS = (BrokenPipeError, ConnectionError, ssl.SSLError, socket.timeout, OSError)

def drive_call(make_request, retries=3):
    """Drive API を呼ぶ。接続が切れていたら service を作り直してやり直す。
    make_request は service を受け取ってリクエストを返す関数。"""
    for attempt in range(retries):
        try:
            return make_request(get_drive_service()).execute(num_retries=2)
        except _CONN_ERRORS:
            _reset_drive_service()
            if attempt == retries - 1:
                raise
            time.sleep(1 + attempt)

@st.cache_resource
def get_gspread_client():
    return gspread.authorize(get_credentials())

DRIVE_IMAGES_FOLDER_ID = st.secrets["drive_images_folder_id"]
DRIVE_SHEETS_FOLDER_ID = st.secrets["drive_sheets_folder_id"]

# 追加画像（2026-12-26 追加）：共有ドライブ「Caption生成」の Caption_1〜120.png を
# annotation フォルダ内の「Caption生成_images」にコピーしたもの（元フォルダはサービス
# アカウントから見えないため）。既存320枚とは別フォルダ・別シートで扱う。
DRIVE_ADD_IMAGES_FOLDER_ID = st.secrets.get(
    "drive_add_images_folder_id", "1SOEbUJeDGnu2DAbjSdDFoV-HQfR8h8fk"
)
ADD_SET_LABEL = "追加画像 (Caption生成)"
# 追加画像の読影は「<アノテーター名>_add」のシートに保存する（例: GT → GT_add）。
# 既存の GT シートとは混ざらない。
ADD_SHEET_SUFFIX = "_add"

def is_added_image(name):
    return name.startswith("Caption_")

# キャプション比較レポート（compare_v5_19_retest_Recall）で使った40サンプル。
# サイドバーのトグルで「この40枚のみ / 全画像」を切り替える。
SUBSET_40 = {
    "BRVO_002.png", "BRVO_009.png", "BRVO_014.png", "BRVO_023.png", "BRVO_031.png",
    "BRVO_034.png", "BRVO_073.png", "BRVO_074.png", "BRVO_077.png", "BRVO_086.png",
    "BRVO_102.png", "BRVO_117.png", "BRVO_118.png", "BRVO_124.png", "BRVO_126.png",
    "BRVO_127.png", "BRVO_135.png", "BRVO_139.png",
    "CAT_006.png", "CAT_010.png", "CAT_027.png", "CAT_036.png", "CAT_038.png",
    "CAT_046.png", "CAT_051.png", "CAT_061.png", "CAT_062.png", "CAT_082.png",
    "CAT_088.png", "CAT_089.png", "CAT_096.png", "CAT_099.png", "CAT_110.png",
    "CAT_111.png", "CAT_149.png", "CAT_156.png", "CAT_165.png", "CAT_174.png",
    "CAT_180.png", "CAT_189.png",
}

# ─── Google Drive: list & fetch images ───────────────────────

@st.cache_data(ttl=300)
def get_image_list(folder_id=None):
    """List image files in the Google Drive folder, sorted by name."""
    folder_id = folder_id or DRIVE_IMAGES_FOLDER_ID
    query = f"'{folder_id}' in parents and mimeType contains 'image/' and trashed=false"
    files, token = [], None
    while True:
        results = drive_call(lambda svc: svc.files().list(
            q=query, fields="nextPageToken,files(id,name)", orderBy="name", pageSize=1000,
            supportsAllDrives=True, includeItemsFromAllDrives=True, pageToken=token,
        ))
        files += [(f["name"], f["id"]) for f in results.get("files", [])]
        token = results.get("nextPageToken")
        if not token:
            break
    if folder_id == DRIVE_ADD_IMAGES_FOLDER_ID:
        # Caption_1, Caption_2, … Caption_120 の数字順に並べる（名前順だと 1,10,100,… になる）
        def _num(item):
            digits = "".join(ch for ch in item[0] if ch.isdigit())
            return (int(digits) if digits else 0, item[0])
        files.sort(key=_num)
    return files

# 表示用に縮小してからキャッシュする。
# 元画像は 1536x768 のPNGで平均782KB。サイドバー表示では 1024px 幅あれば
# 判読に十分で、JPEG(q=85)に変換すると 934KB → 91KB（約1/10）になる。
# メモリ削減と、キャッシュ命中時の描画高速化の両方に効く。
DISPLAY_MAX_W = 1024
DISPLAY_JPEG_Q = 85

@st.cache_data(ttl=3600, max_entries=12)
def download_image(file_id):
    """Download from Drive, downscale to display size, cache as JPEG bytes."""
    for attempt in range(3):
        try:
            service = get_drive_service()
            request = service.files().get_media(fileId=file_id, supportsAllDrives=True)
            buf = io.BytesIO()
            downloader = MediaIoBaseDownload(buf, request)
            done = False
            while not done:
                _, done = downloader.next_chunk(num_retries=2)
            break
        except _CONN_ERRORS:
            _reset_drive_service()
            if attempt == 2:
                raise
            time.sleep(1 + attempt)
    buf.seek(0)
    try:
        im = Image.open(buf)
        if im.mode != "RGB":
            im = im.convert("RGB")
        # 幅が DISPLAY_MAX_W を超える場合だけ縮小（小さい画像は拡大しない）
        if im.width > DISPLAY_MAX_W:
            im.thumbnail((DISPLAY_MAX_W, im.height * DISPLAY_MAX_W), Image.LANCZOS)
        out = io.BytesIO()
        im.save(out, "JPEG", quality=DISPLAY_JPEG_Q, optimize=True)
        return out.getvalue()
    except Exception:
        # 変換に失敗したら元データをそのまま返す（表示できなくなるより良い）
        buf.seek(0)
        return buf.read()

def preload_nearby_images(current_idx, image_ids_list, count=2):
    """Preload next few images into cache."""
    for i in range(1, count + 1):
        next_idx = current_idx + i
        if next_idx < len(image_ids_list):
            name, fid = image_ids_list[next_idx]
            download_image(fid)  # result is cached

# ─── Per-annotator Google Sheets ─────────────────────────────

HEADER_ROW = [
    "image", "annotator", "saved_at",
    "scan_type", "scan_location", "quality",
    # 部位（fovea/extrafovea）を区別しない統合列
    "VRI", "intraretinal", "outer_retina", "choroid",
    "negative_findings",
    "L2_abnormality", "L3_management", "caption", "auto_caption",
    # auto_caption と同じ内容を構造化したもの（学習パイプラインにそのまま渡せる）
    "auto_JSON",
    "raw_json",
]

class SheetNotFound(Exception):
    """指定アノテーターのシートがまだ無い。作成はボタン経由のみ。"""
    def __init__(self, annotator):
        self.annotator = annotator
        super().__init__(f"sheet not found for annotator: {annotator}")

def _api_call_with_retry(func, retries=3):
    """Retry API calls on transient errors."""
    for attempt in range(retries):
        try:
            return func()
        except Exception as e:
            if attempt < retries - 1:
                time.sleep(2 ** attempt)
                continue
            raise

# v2: 部位（fovea/extrafovea）統合・フルスペル化に伴い列構造を変更。
# 旧シート（OCT_annotations_<名前>）はそのまま残り、過去データは失われない。
SHEET_PREFIX = "OCT_annotations_v2_"

def _sheet_name(annotator):
    return f"{SHEET_PREFIX}{annotator}"

def _find_sheet_files(sheet_name):
    """同名シートを作成日時の古い順で返す。共有ドライブ対応のフラグは必須。"""
    service = get_drive_service()
    query = (
        f"'{DRIVE_SHEETS_FOLDER_ID}' in parents "
        f"and name='{sheet_name}' "
        f"and mimeType='application/vnd.google-apps.spreadsheet' "
        f"and trashed=false"
    )
    results = _api_call_with_retry(lambda: service.files().list(
        q=query, fields="files(id,name,createdTime)",
        supportsAllDrives=True, includeItemsFromAllDrives=True,
    ).execute())
    # 万一同名が重複しても、最古＝実データのある本物を必ず選ぶ。
    return sorted(results.get("files", []), key=lambda f: f.get("createdTime", ""))

@st.cache_data(ttl=60)
def list_annotators():
    """シートフォルダに実在する v2 アノテーター名を返す（新しい順ではなく名前順）。"""
    service = get_drive_service()
    query = (
        f"'{DRIVE_SHEETS_FOLDER_ID}' in parents "
        f"and mimeType='application/vnd.google-apps.spreadsheet' "
        f"and trashed=false"
    )
    try:
        results = _api_call_with_retry(lambda: service.files().list(
            q=query, fields="files(id,name)", pageSize=200,
            supportsAllDrives=True, includeItemsFromAllDrives=True,
        ).execute())
    except Exception:
        return []
    names = set()
    for f in results.get("files", []):
        name = f.get("name", "")
        # 旧形式（v2_ なし）は列構造が違い現行アプリでは扱えないため出さない。
        if name.startswith(SHEET_PREFIX):
            who = name[len(SHEET_PREFIX):].strip()
            # 追加画像用の「<名前>_add」は画像セットで自動的に切り替えるので一覧に出さない
            if who and not who.endswith(ADD_SHEET_SUFFIX):
                names.add(who)
    return sorted(names)

def create_annotator_sheet(annotator):
    """新規アノテーターのシートを明示的に作成する（ボタン押下時のみ呼ぶ）。

    打鍵のたびに走る get_or_create ではなく、この関数だけが作成の入口。
    直前にもう一度検索し、同時タブでの二重作成も可能な限り防ぐ。
    """
    sheet_name = _sheet_name(annotator)
    existing = _find_sheet_files(sheet_name)
    if existing:
        return False  # 既にあるので作らない
    service = get_drive_service()
    file_metadata = {
        "name": sheet_name,
        "mimeType": "application/vnd.google-apps.spreadsheet",
        "parents": [DRIVE_SHEETS_FOLDER_ID],
    }
    created = _api_call_with_retry(lambda: service.files().create(
        body=file_metadata, fields="id",
        supportsAllDrives=True,
    ).execute())
    gc = get_gspread_client()
    sh = _api_call_with_retry(lambda: gc.open_by_key(created["id"]))
    _ensure_header(sh.sheet1)
    list_annotators.clear()
    return True

def _ensure_header(ws):
    try:
        first_cell = ws.acell("A1").value
    except Exception:
        first_cell = None
    if first_cell != "image":
        ws.update("A1", [HEADER_ROW], value_input_option="RAW")

def _get_sheet(annotator):
    """既存シートを取得する。無ければ SheetNotFound を送出し、勝手に作らない。"""
    cache_key = f"_ws_cache_{annotator}"
    if cache_key in st.session_state:
        return st.session_state[cache_key]

    files = _find_sheet_files(_sheet_name(annotator))
    if not files:
        raise SheetNotFound(annotator)

    gc = get_gspread_client()
    sh = _api_call_with_retry(lambda: gc.open_by_key(files[0]["id"]))
    ws = sh.sheet1
    _ensure_header(ws)

    st.session_state[cache_key] = ws
    return ws

def _load_all_annotations(annotator):
    """Load all annotations from sheet into session_state cache."""
    cache_key = f"_ann_cache_{annotator}"
    if cache_key not in st.session_state:
        ws = _get_sheet(annotator)
        try:
            records = _api_call_with_retry(lambda: ws.get_all_records())
        except Exception:
            records = []
        ann_dict = {}
        for rec in records:
            img = rec.get("image", "")
            raw = rec.get("raw_json", "")
            if img and raw:
                try:
                    ann_dict[img] = json.loads(raw)
                except json.JSONDecodeError:
                    pass
        st.session_state[cache_key] = ann_dict
    return st.session_state[cache_key]

def load_annotation(image_name, annotator):
    """Load annotation from cache (fetched once per session)."""
    return _load_all_annotations(annotator).get(image_name, {})

def save_annotation(data, image_name, annotator):
    """Save annotation to the annotator's Google Sheet (upsert)."""
    data["_meta"] = {
        "image": image_name,
        "annotator": annotator,
        "saved_at": datetime.now().isoformat(),
    }
    ws = _get_sheet(annotator)
    all_values = _api_call_with_retry(lambda: ws.get_all_values())

    target_row = None
    for i, row_vals in enumerate(all_values):
        if i == 0:
            continue
        if len(row_vals) >= 1 and row_vals[0] == image_name:
            target_row = i + 1
            break

    flat = flatten_to_row(data)
    row_data = [flat.get(h, "") for h in HEADER_ROW]

    if target_row:
        end_col = chr(64 + len(HEADER_ROW)) if len(HEADER_ROW) <= 26 else "T"
        _api_call_with_retry(lambda: ws.update(
            f"A{target_row}:{end_col}{target_row}", [row_data], value_input_option="RAW"
        ))
    else:
        _api_call_with_retry(lambda: ws.append_row(row_data, value_input_option="RAW"))

    # Update local cache
    ann_cache_key = f"_ann_cache_{annotator}"
    if ann_cache_key in st.session_state:
        st.session_state[ann_cache_key][image_name] = data

def get_done_set(annotator):
    """Return set of image names that have been annotated."""
    return set(_load_all_annotations(annotator).keys())

# ─── Flatten ─────────────────────────────────────────────────

def flatten_to_row(data):
    meta = data.get("_meta", {})
    row = {
        "image": meta.get("image", ""),
        "annotator": meta.get("annotator", ""),
        "saved_at": meta.get("saved_at", ""),
        "scan_type": data.get("scan_type", ""),
        "scan_location": data.get("scan_loc", ""),
        "quality": data.get("quality", ""),
    }
    # 部位を区別せず、カテゴリ単位（VRI / intraretinal / outer_retina / choroid）に集約。
    # 過去データが fovea/extrafovea 別に入っていても、ここで1つにまとめて出力する。
    loc_findings = data.get("L1_loc_findings", {})
    cat_merged = {"VRI": [], "intraretinal": [], "outer_retina": [], "choroid": []}
    for loc_key, loc_data in loc_findings.items():
        if not isinstance(loc_data, dict):
            continue
        for cat_name, findings in loc_data.items():
            base = cat_name.replace("-1", "").replace("-2", "")
            if "VRI" in base:
                cat_short = "VRI"
            elif "Intraretinal" in base:
                cat_short = "intraretinal"
            elif "Outer" in base:
                cat_short = "outer_retina"
            elif "Choroid" in base:
                cat_short = "choroid"
            else:
                continue
            for f in (findings or []):
                if f not in cat_merged[cat_short]:
                    cat_merged[cat_short].append(f)
    for cat_short, findings in cat_merged.items():
        row[cat_short] = "; ".join(findings) if findings else ""

    row["negative_findings"] = "; ".join(data.get("L1_neg", []))
    row["L2_abnormality"] = data.get("L2", "")
    row["L3_management"] = data.get("L3_mgmt", "")

    row["caption"] = data.get("caption", "")
    row["auto_caption"] = generate_caption(data)
    row["auto_JSON"] = generate_auto_json(data)
    row["raw_json"] = json.dumps(data, ensure_ascii=False)
    return row

# ─── Auto Caption Generation ─────────────────────────────────

# ─── Auto Caption Generation (改訂版) ─────────────────────────

# フルスペル対応表（確定版）
FULLSPELL = {
    "PVD": "posterior vitreous detachment (PVD)",
    "ERM": "epiretinal membrane (ERM)",
    "VMT": "vitreomacular traction (VMT)",
    "VH": "vitreous hemorrhage (VH)",
    "IRF": "intraretinal fluid (IRF)",
    "hemorrhage": "retinal hemorrhage",
    "retinal thickening": "retinal thickening",
    "tractional thickening": "tractional retinal thickening",
    "inner thinning": "inner retinal thinning",
    "hyperreflective foci": "hyperreflective foci",
    "hard exudates": "hard exudates",
    "SRF": "subretinal fluid (SRF)",
    "subretinal hemorrhage": "subretinal hemorrhage",
    "PED": "pigment epithelial detachment (PED)",
    "SHRM": "subretinal hyperreflective material (SHRM)",
    "EZ disruption": "ellipsoid zone (EZ) disruption",
    "outer atrophy": "outer retinal atrophy",
    "drusen": "drusen",
    "choroidal thickening": "choroidal thickening",
    "choroidal thinning": "choroidal thinning",
}
# 陰性所見は "No {名詞句} is identified." の形の文にして出力する。
# そのため値は「否定される対象の名詞句」を持つ（先頭の "no" は付けない）。
# EZ は「intact（正常）」ではなく「disruption（異常）」を否定する形にする。
NEG_FULLSPELL = {
    "no SRF":    "subretinal fluid (SRF)",
    "no IRF":    "intraretinal fluid (IRF)",
    "no PED":    "pigment epithelial detachment (PED)",
    "EZ intact": "ellipsoid zone (EZ) disruption",
    "no ERM":    "epiretinal membrane (ERM)",
    # 2026-12-26 追加（ユーザー指示「陰性所見にPED,ドルーゼンも追加。6つになるね」）
    "no drusen": "drusen",
}

# ─── Image quality ───────────────────────────────────────────
# Excellent : 網膜表層から網膜色素上皮まで明瞭に観察でき、構造評価が可能
# Acceptable: 一部に評価困難な領域を認めるが、全体として構造評価可能
# Poor      : ノイズのため大部分で評価困難であり、構造評価ができない
#
# "fair" は「まあまあ」とも取れて曖昧なため "Acceptable"（評価に耐える）に改めた。
# キャプション上は usable / unusable の二分で扱い、Poor のみ所見を出さず固定文にする。
QUALITY_OPTS = ["Excellent", "Acceptable", "Poor"]
QUALITY_UNUSABLE = {"poor"}
CAPTION_UNUSABLE = "Image quality is insufficient for reliable OCT interpretation."

# 旧ラベル → 新ラベル（既存シートの読み込み時に吸収する）
QUALITY_MIGRATE = {"good": "Excellent", "fair": "Acceptable", "poor": "Poor"}

def normalize_quality(value):
    """保存済みの値を現行ラベルに正規化する。未知の値は Excellent に倒す。"""
    v = (value or "").strip()
    if v in QUALITY_OPTS:
        return v
    return QUALITY_MIGRATE.get(v.lower(), "Excellent")


def _join_english_list(items):
    if not items:
        return ""
    if len(items) == 1:
        return items[0]
    if len(items) == 2:
        return f"{items[0]} and {items[1]}"
    return ", ".join(items[:-1]) + ", and " + items[-1]


def _join_negative_list(items):
    """否定文用の連結。"No A or B is identified." の形にするため or でつなぐ。"""
    if not items:
        return ""
    if len(items) == 1:
        return items[0]
    if len(items) == 2:
        return f"{items[0]} or {items[1]}"
    return ", ".join(items[:-1]) + ", or " + items[-1]


def _full(name):
    """所見名をフルスペル(略語)へ。未定義はそのまま。"""
    return FULLSPELL.get(name, name)


# 解剖学的な層（キャプションでの記述順）。カテゴリ名→層への対応。
LAYER_ORDER = ["VRI", "intraretinal", "outer_retina", "choroid"]
LAYER_PREFIX = {
    "VRI":          "At the vitreoretinal interface",
    "intraretinal": "In the inner retina",
    "outer_retina": "In the outer retina",
    "choroid":      "In the choroid",
}

def _category_to_layer(cat_name):
    """UIのカテゴリ名（VRI / Intraretinal-1 / Outer retina-2 / Choroid など）を層に対応づける。"""
    base = cat_name.replace("-1", "").replace("-2", "")
    if "VRI" in base:
        return "VRI"
    if "Intraretinal" in base:
        return "intraretinal"
    if "Outer" in base:
        return "outer_retina"
    if "Choroid" in base:
        return "choroid"
    return None

# 所見名を変更したときの旧名→新名。保存済みデータを読む側で吸収するので、
# シートを書き換えなくても過去データがそのまま扱える。
FINDING_RENAME = {
    # 陰性側が "no PED"（漿液性に限定しない）なので、肯定・否定で粒度を揃える
    "serous PED": "PED",
}

def normalize_finding(name):
    return FINDING_RENAME.get(name, name)


def _collect_findings_by_layer(data):
    """所見を層ごとに集約（層内・全体とも重複除去、順序維持）。戻り値: {layer: [findings...]}"""
    loc_findings = data.get("L1_loc_findings", {})
    by_layer = {k: [] for k in LAYER_ORDER}
    seen_global = set()  # 同じ所見が複数カテゴリに入っていても1回だけ
    for loc_data in loc_findings.values():
        if not isinstance(loc_data, dict):
            continue
        for cat_name, findings_list in loc_data.items():
            layer = _category_to_layer(cat_name)
            if layer is None:
                continue
            for f in (findings_list or []):
                f = normalize_finding(f)
                if f and f != "other" and f not in seen_global:
                    seen_global.add(f)
                    by_layer[layer].append(f)
    return by_layer


def generate_caption(data):
    """Deterministic English caption. 解剖学的な層（硝子体網膜界面/内層/外層/脈絡膜）ごとに所見を記述。
    - Poor（unusable）：所見を一切出さず、固定の refusal statement のみ
    - Excellent / Acceptable（usable）：画質には言及せず、所見のみを記述
    - 構成：(所見なしのみ L2) → 所見 → 陰性所見 → L3
    """
    sentences = []

    by_layer = _collect_findings_by_layer(data)
    findings_all = [f for layer in LAYER_ORDER for f in by_layer[layer]]
    has_findings = len(findings_all) > 0

    # 1. Image quality
    # usable / unusable の二分で扱う。unusable（poor）の画像に無理に所見を
    # 書かせると hallucination を助長するため、固定文だけを教師データとする。
    # usable の場合は画質に言及しない（毎回入る定型句はモデルにとって情報量が
    # なく、"良い画像" のキャプションに常駐するノイズになるため）。
    quality = (data.get("quality") or "").strip().lower()
    if quality in QUALITY_UNUSABLE:
        return CAPTION_UNUSABLE

    # 2. Abnormality presence
    # 所見がある場合は "Abnormal findings are present." を出さない
    # （所見そのものを列挙するので冗長なため）。
    # 所見が無いときだけ、normal / uncertain に応じて1文を出す。
    # L2 の選択・保存・自動補正（reconcile_annotation）は従来どおり動く。
    abnormality = (data.get("L2") or "").strip().lower()
    if not has_findings:
        if abnormality == "normal":
            sentences.append("No definite OCT abnormality is identified.")
        elif abnormality == "uncertain":
            sentences.append(
                "No definite OCT abnormality can be determined from this image."
            )

    # 3. Findings（層ごとに1文ずつ・フルスペル）
    if has_findings:
        for layer in LAYER_ORDER:
            items = by_layer[layer]
            if not items:
                continue
            expanded = [_full(f) for f in items]
            findings_text = _join_english_list(expanded)
            verb = "is" if len(expanded) == 1 else "are"
            sentences.append(f"{LAYER_PREFIX[layer]}, {findings_text} {verb} observed.")

    # 4. Negative findings
    # "Negative findings: ..." というラベル形式をやめ、通常の英文で出力する。
    # 例：No intraretinal fluid (IRF) or subretinal fluid (SRF) is identified.
    neg_list = data.get("L1_neg", [])
    valid_neg = [NEG_FULLSPELL.get(n, n) for n in neg_list if n and n.strip()]
    if valid_neg:
        sentences.append(f"No {_join_negative_list(valid_neg)} is identified.")

    # 5. Management（文末）
    # OCT画像1枚から断定できるのは方針の候補までなので、"is recommended" のような
    # 強い言い方は避け、推定の強さに見合う語調に揃える。
    # 経過観察のみ、消極的選択で断定してよいため "is appropriate" とする。
    mgmt = (data.get("L3_mgmt") or "").strip().lower()
    if mgmt == "observation":
        sentences.append("Observation is appropriate.")
    elif mgmt == "further exam":
        sentences.append("Further examination may be warranted.")
    elif mgmt == "treatment":
        sentences.append("Treatment may be considered.")

    return " ".join(sentences)


# 層キー → JSON でのキー名（UI都合の名前を出さず、解剖学的な名前で書く）
LAYER_JSON_KEY = {
    "VRI":          "vitreoretinal_interface",
    "intraretinal": "inner_retina",
    "outer_retina": "outer_retina",
    "choroid":      "choroid",
}

def generate_auto_json(data):
    """auto_caption と同じ内容を構造化した JSON を返す（文字列）。

    キャプションが文で述べていることを、そのまま機械可読にしたもの。
    生成規則は generate_caption と一対一に対応させる：
      - Poor（unusable）なら {"usable": false} だけ。所見も理由も入れない
      - usable なら画質には触れず、所見・陰性所見・L2・L3 を入れる
      - L2 は usable なら常に入れる（スキーマを一定にするため）
    所見名はキャプションと揃えてフルスペル(略語)にする。

    ★caption 本文は入れない。
      「キャプションで学習」と「JSONで学習」を比較する実験を行うため、
      2条件の教師データは排他でなければならない。JSON に caption を含めると
      条件Bが条件Aを包含し、差が構造化の効果なのか情報量の差なのか
      切り分けられなくなる。文が必要なときは auto_caption 列を参照する。
    """
    by_layer = _collect_findings_by_layer(data)
    has_findings = any(by_layer[layer] for layer in LAYER_ORDER)
    quality = (data.get("quality") or "").strip().lower()

    if quality in QUALITY_UNUSABLE:
        # usable:false になるのは quality が Poor のときだけなので、
        # 理由を持たせても false から一意に決まり情報量がない。
        # 「所見を出さない」という判断だけを教師信号にする。
        return json.dumps({"usable": False}, ensure_ascii=False)

    findings = {}
    for layer in LAYER_ORDER:
        items = by_layer[layer]
        if items:
            findings[LAYER_JSON_KEY[layer]] = [_full(f) for f in items]

    neg = [NEG_FULLSPELL.get(x, x) for x in (data.get("L1_neg") or []) if x and x.strip()]

    # 方針は、キャプションが文を出すものだけを入れる。
    # "no abnormality" はキャプションでは文にしないので JSON にも入れない
    # （入れると JSON 側だけ情報が多くなり、文 vs 構造の比較が不公平になる）。
    mgmt = (data.get("L3_mgmt") or "").strip()

    # abnormality は usable なら常に入れる。
    # キャプションは「所見があれば異常は自明」として文を省くが、それは自然言語の
    # 冗長性排除であって、構造化データでは逆にスキーマが不統一になり扱いにくい。
    # abnormal は findings が空でないことから導出できる値なので、常に持たせても
    # キャプションにない情報が増えるわけではない（等価性は保たれる）。
    out = {
        "usable": True,
        "abnormality": (data.get("L2") or "").strip() or None,
        "findings": findings,                 # 所見が無い層はキーごと出さない
        "negative_findings": neg,
    }
    if mgmt in ("observation", "further exam", "treatment"):
        out["management"] = mgmt

    return json.dumps(out, ensure_ascii=False)


# ─── Findings definitions ────────────────────────────────────

FOVEA_CATEGORIES = {
    "VRI":              ["PVD", "ERM", "VMT"],
    "Intraretinal-1":   ["IRF", "hemorrhage", "retinal thickening", "tractional thickening"],
    "Intraretinal-2":   ["inner thinning", "hyperreflective foci", "hard exudates"],
    "Outer retina-1":   ["SRF", "subretinal hemorrhage", "PED"],
    "Outer retina-2":   ["SHRM", "EZ disruption", "outer atrophy", "drusen"],
}

EXTRAFOVEA_CATEGORIES = {
    "VRI":              ["PVD", "ERM", "VMT"],
    "Intraretinal-1":   ["IRF", "hemorrhage", "retinal thickening", "tractional thickening"],
    "Intraretinal-2":   ["inner thinning", "hyperreflective foci", "hard exudates"],
    "Outer retina-1":   ["SRF", "subretinal hemorrhage", "PED"],
    "Outer retina-2":   ["SHRM", "EZ disruption", "outer atrophy", "drusen"],
    "Choroid":          ["choroidal thickening", "choroidal thinning"],
}

# 部位（fovea/extrafovea）を区別しない統合カテゴリ（Choroid を含む上位集合）。
# 保存時はこの1セットを従来の "Fovea (<500um)" キーに入れて、既存の列構造・過去データを壊さない。
# VH（vitreous hemorrhage）は 2026-12-26 に選択肢から外した（ユーザー指示）。
# 既存GTには VH の記録が0件で、過去データの表示用に FULLSPELL の "VH" は残している。
FINDING_CATEGORIES = {
    "VRI":              ["PVD", "ERM", "VMT"],
    "Intraretinal-1":   ["IRF", "hemorrhage", "retinal thickening", "tractional thickening"],
    "Intraretinal-2":   ["inner thinning", "hyperreflective foci", "hard exudates"],
    "Outer retina-1":   ["SRF", "subretinal hemorrhage", "PED"],
    "Outer retina-2":   ["SHRM", "EZ disruption", "outer atrophy", "drusen"],
    "Choroid":          ["choroidal thickening", "choroidal thinning"],
}
UNIFIED_LOC_KEY = "Fovea (<500um)"   # 統合後の保存先キー（過去データ互換のため既存キー名を流用）

# 陰性所見は6つ（2026-12-26 に "no drusen" を追加。それ以前の保存データは5つのまま）
NEG_FINDINGS = ["no SRF", "no IRF", "no PED", "EZ intact", "no ERM", "no drusen"]

# Mapping: positive finding -> negative to auto-deselect
POS_TO_NEG = {
    "SRF": "no SRF",
    "IRF": "no IRF",
    "PED": "no PED",
    "EZ disruption": "EZ intact",
    "ERM": "no ERM",
    "drusen": "no drusen",
}


def reconcile_annotation(loc_findings, neg_checked, l2, mgmt):
    """入力内容の整合を取る（Auto Generate / Save 時に呼ぶ）。
    フォーム化で入力中はリアルタイム連動しないため、確定時にまとめて補正する。
    返り値: (neg_checked, l2, mgmt, has_findings)
    """
    # 陽性所見を集める
    positives = set()
    for loc_data in loc_findings.values():
        if isinstance(loc_data, dict):
            for finds in loc_data.values():
                for f in (finds or []):
                    f = normalize_finding(f)
                    if f and f != "other":
                        positives.add(f)
    has_findings = len(positives) > 0

    # 1) 陽性↔陰性の矛盾を解消（陽性がある陰性所見は外す）
    drop_neg = {neg for pos, neg in POS_TO_NEG.items() if pos in positives}
    neg_checked = [n for n in neg_checked if n not in drop_neg]

    # 2) 所見があれば L2 を abnormal に、なければ normal に補正
    if has_findings:
        l2 = "abnormal"
    elif l2 == "abnormal":
        l2 = "normal"

    # 3) 所見があるのに方針が「no abnormality」なら observation に、
    #    所見が無いのに治療系なら no abnormality に補正
    if has_findings and mgmt == "no abnormality":
        mgmt = "observation"
    elif not has_findings and mgmt in ("observation", "further exam", "treatment"):
        mgmt = "no abnormality"

    return neg_checked, l2, mgmt, has_findings

# ─── Image list ──────────────────────────────────────────────

images_info = get_image_list()
if not images_info:
    st.error("No images found in Google Drive folder. Check folder ID and permissions.")
    st.stop()

# 画像セットの切替。デフォルトは全画像。
# - 40 subset : キャプション比較で使った40枚のみ
# - All except 40 : 全画像から上記40枚を除いた残り
# - All images : Driveの全画像
# 追加120枚だけを表示するモードを、ボタン1つで切り替えられるようにする（2026-12-26）。
# on_click でラジオの値（session_state["image_set"]）を書き換える（ウィジェット生成前に走る）。
def _set_image_set(value):
    st.session_state["image_set"] = value

# 画像はサイドバーのいちばん上に出す（2026-12-26）。以前は操作ボタンの下にあり、
# ノートPCの画面だとスクロールしないと見えなかった。st.sidebar.container() で
# 先に場所だけ確保し、画像が決まったあと（下の方）で中身を入れる。
_img_slot = st.sidebar.container()

# 既定は All images。index= と session_state の併用は警告になるので、初期値はここで入れる。
if "image_set" not in st.session_state:
    st.session_state["image_set"] = "All images"

if st.session_state.get("image_set") == ADD_SET_LABEL:
    st.sidebar.button("↩ すべて（既存320枚）に戻す", key="btn_show_all",
                      on_click=_set_image_set, args=("All images",),
                      use_container_width=True)
else:
    st.sidebar.button("🆕 追加120枚のみ表示", key="btn_show_add", type="primary",
                      on_click=_set_image_set, args=(ADD_SET_LABEL,),
                      use_container_width=True)

image_set = st.sidebar.radio(
    "Image set",
    ["40 subset", "All except 40", "All images", ADD_SET_LABEL],
    key="image_set",
    help="40 subset=対象40枚のみ／All except 40=全画像から40枚を除いた残り／All images=既存320枚／"
         "追加画像=Caption生成の120枚（保存先は「<アノテーター名>_add」のシート）。",
)
IS_ADD_SET = image_set == ADD_SET_LABEL
if IS_ADD_SET:
    images_info = get_image_list(DRIVE_ADD_IMAGES_FOLDER_ID)
    if not images_info:
        st.error("追加画像フォルダに画像が見つかりません。")
        st.stop()
elif image_set == "40 subset":
    filtered = [(n, i) for (n, i) in images_info if n in SUBSET_40]
    if filtered:
        images_info = filtered
    else:
        st.sidebar.warning("40枚のうちDriveに見つかった画像がありません。全画像を表示します。")
elif image_set == "All except 40":
    filtered = [(n, i) for (n, i) in images_info if n not in SUBSET_40]
    if filtered:
        images_info = filtered
    else:
        st.sidebar.warning("40枚を除いた残りの画像がありません。全画像を表示します。")

images = [name for name, _ in images_info]
image_ids = {name: fid for name, fid in images_info}
total = len(images)
_set_label = {"40 subset": "40枚のみ", "All except 40": "40枚を除く残り", "All images": "全画像",
              ADD_SET_LABEL: "追加画像"}[image_set]
st.sidebar.caption(f"{_set_label}: {total} 枚")

# ─── Sidebar: image + navigation (fixed, doesn't scroll with main) ───

# 画像パネル幅：Streamlitのsliderだと動かすたびに全体がrerunし、フォーム再描画で
# 重くなる＋"Bad message format"を誘発する。そこでrerunしない純クライアント側の
# レンジ入力（components.htmlのiframe内でJS実行）にして、親ドキュメントの
# CSS変数 --sb-w を直接書き換える（Pythonは一切走らない）。値はlocalStorageに保存。
# サイドバーの境目（右端）をドラッグしても同じ幅が変わる（2026-12-26）。
with st.sidebar:
    st.markdown("**Image panel width**")
    components.html("""
    <div style="display:flex;align-items:center;gap:8px;font-size:13px;font-family:sans-serif;">
      <span>300</span>
      <input id="sbw-range" type="range" min="300" max="1200" step="10" style="flex:1;" />
      <span>1200</span>
      <span id="sbw-val" style="min-width:38px;text-align:right;font-weight:600;"></span>
    </div>
    <script>
    (function(){
      var pdoc = window.parent.document;
      var root = pdoc.documentElement;
      var KEY = 'oct_sb_w';
      var range = document.getElementById('sbw-range');
      var valEl = document.getElementById('sbw-val');
      function clamp(px){ return Math.min(+range.max, Math.max(+range.min, px)); }
      var saved = clamp(parseInt(window.parent.localStorage.getItem(KEY), 10) || 500);
      // いまの幅。スライダーは10px刻みに丸められるので、range.value ではなくこちらを正とする。
      var cur = saved;
      function sidebar(){ return pdoc.querySelector('[data-testid="stSidebar"]'); }

      // 幅の適用のみを行う（localStorageへの保存は呼び出し側で制御する）。
      // observer から呼ばれる経路でも安全なよう、副作用を最小にしておく。
      function isCollapsed(sb){
        return sb.getAttribute('data-collapsed') === 'true' || sb.getAttribute('aria-expanded') === 'false';
      }
      function clearWidth(sb){
        ['width','min-width','max-width'].forEach(function(p){ sb.style.removeProperty(p); });
        var inner = sb.querySelector(':scope > div:first-child');
        if (inner) inner.style.removeProperty('width');
      }
      function applyWidth(px){
        cur = px;
        range.value = px;
        var w = px + 'px';
        root.style.setProperty('--sb-w', w);
        // インライン !important でStreamlit側のCSSに確実に勝たせる
        // （閉じている間は幅を外し、折りたたみで完全に隠れるようにする）
        var sb = sidebar();
        if (sb && isCollapsed(sb)){ clearWidth(sb); }
        else if (sb){
          sb.style.setProperty('width', w, 'important');
          sb.style.setProperty('min-width', w, 'important');
          sb.style.setProperty('max-width', w, 'important');
          var inner = sb.querySelector(':scope > div:first-child');
          if (inner) inner.style.setProperty('width', w, 'important');
        }
        if (valEl) valEl.textContent = px;
      }
      // ユーザー操作時のみ localStorage に保存する。
      // observer 経由の再適用で毎回保存すると同期I/Oが高頻度で走るため分離した。
      function apply(px){
        applyWidth(px);
        window.parent.localStorage.setItem(KEY, px);
      }
      apply(saved);
      range.addEventListener('input', function(){ apply(parseInt(range.value, 10)); });
      // Streamlitがrerunでsidebarのstyle/幅を上書きしても、その変化を検知して
      // 現在値を再適用する。rerunでこのscriptが再実行されても、observerが
      // 重複しないよう前回分を切る。
      //
      // 【無限ループ対策】
      // 再適用は sb.style を書き換えるので、それ自体が observer を再発火させる。
      // 以前は真偽フラグで抑止していたが、observer のコールバックは非同期
      // (マイクロタスク) で呼ばれるため、フラグを false に戻した後に通知が届き
      // 抑止できずループしていた。そこで「再適用の前に observer を切り、
      // 適用後に繋ぎ直す」方式にする。自分の変更は監視対象外の時間帯に起きるため、
      // 原理的に自己発火しない。
      //
      // 判定も getComputedStyle の実効値で行う。style.width は !important 付きで
      // 設定した値と表記が一致しないことがあり、毎回「不一致」と誤判定して
      // 再適用を繰り返す原因になっていた。
      var sb = sidebar();
      if (sb && window.parent.MutationObserver){
        if (window.parent.__octSbwObserver){ window.parent.__octSbwObserver.disconnect(); }
        var mo = new window.parent.MutationObserver(function(){
          var want = cur;
          if (isCollapsed(sb)){
            if (sb.style.getPropertyValue('width')){
              mo.disconnect(); clearWidth(sb);
              mo.observe(sb, {attributes:true, attributeFilter:['style','data-collapsed','aria-expanded']});
            }
            return;
          }
          var now  = parseInt(window.parent.getComputedStyle(sb).width, 10);
          // 1px未満の差は無視（小数丸めで揺れるため）
          if (isNaN(now) || Math.abs(now - want) < 1) return;
          mo.disconnect();                 // 自分の変更を監視しない
          applyWidth(want);                // localStorageは触らない
          mo.observe(sb, {attributes:true, attributeFilter:['style','data-collapsed','aria-expanded']});
        });
        mo.observe(sb, {attributes:true, attributeFilter:['style','data-collapsed','aria-expanded']});
        window.parent.__octSbwObserver = mo;
      }

      // ── 境目のドラッグ ──
      // Streamlit自前のリサイズは、上で付けた !important の幅に負けて効かない。
      // そこで境目につまみを重ね、スライダーと同じ apply() を呼ぶ（見た目は冒頭のCSS）。
      // サイドバーの子要素にしておくと、幅の変更や開閉にそのまま付いてくる。
      // このscriptが再実行されたときは、前回のつまみを捨てて作り直す。
      var oldGrip = pdoc.getElementById('oct-sb-grip');
      if (oldGrip) oldGrip.remove();
      root.classList.remove('oct-sb-dragging');
      if (sb){
        var grip = pdoc.createElement('div');
        grip.id = 'oct-sb-grip';
        grip.title = 'ドラッグして幅を変更';
        var start = null;                          // ドラッグ中だけ {x, w} が入る
        grip.addEventListener('pointerdown', function(e){
          if (e.button !== 0) return;
          e.preventDefault();
          grip.setPointerCapture(e.pointerId);     // 速く動かしても、iframeの上でも追従する
          start = {x: e.clientX, w: sb.getBoundingClientRect().width};
          root.classList.add('oct-sb-dragging');
        });
        grip.addEventListener('pointermove', function(e){
          if (!start) return;
          // 境目が窓の外に出ると次につかめなくなるので、窓の幅でも止める。
          var px = Math.min(start.w + e.clientX - start.x, window.parent.innerWidth - 40);
          apply(clamp(Math.round(px)));
        });
        ['pointerup', 'pointercancel', 'lostpointercapture'].forEach(function(type){
          grip.addEventListener(type, function(){
            start = null;
            root.classList.remove('oct-sb-dragging');
          });
        });
        sb.appendChild(grip);
      }
    })();
    </script>
    """, height=44)
# ─── Annotator の選択 ────────────────────────────────────────
# 既存シートは選択式。テキスト入力のたびにシートが作られると、打鍵途中の名前
# （例: "GT" を打つ途中の "G"/"GR"）や同時タブでの競合で空シートが増殖するため、
# 作成は下の「Create」ボタンを押したときだけに限定する。
existing_annotators = list_annotators()

if not existing_annotators:
    st.sidebar.warning("No annotator sheets found.")
    annotator = None
else:
    if "annotator_select" not in st.session_state:
        default_idx = existing_annotators.index("default") if "default" in existing_annotators else 0
        st.session_state["annotator_select"] = existing_annotators[default_idx]
    # 直前に作成した名前が一覧に無い場合（キャッシュ遅延）に備えて丸める
    if st.session_state["annotator_select"] not in existing_annotators:
        st.session_state["annotator_select"] = existing_annotators[0]
    annotator = st.sidebar.selectbox(
        "Annotator", existing_annotators, key="annotator_select",
    )

with st.sidebar.expander("➕ Add new annotator"):
    new_name = st.text_input("New annotator name", key="new_annotator_name")
    if st.button("Create", key="create_annotator_btn"):
        cleaned = (new_name or "").strip()
        if not cleaned:
            st.warning("Enter a name first.")
        elif cleaned in existing_annotators:
            st.info(f"'{cleaned}' already exists — select it above.")
        else:
            try:
                created = create_annotator_sheet(cleaned)
            except Exception as e:
                st.error(f"Could not create sheet: {e}")
            else:
                st.session_state["annotator_select"] = cleaned
                if created:
                    st.success(f"Created sheet for '{cleaned}'.")
                else:
                    st.info(f"'{cleaned}' already existed — switched to it.")
                st.rerun()

if not annotator:
    st.warning("Create an annotator in the sidebar to start.")
    st.stop()

if IS_ADD_SET:
    # 追加画像は「<名前>_add」のシートに保存し、既存シートと混ぜない
    annotator = f"{annotator}{ADD_SHEET_SUFFIX}"
    st.sidebar.markdown(
        f"<div style='background:#d9480f;color:#fff;padding:4px 8px;border-radius:6px;"
        f"font-weight:600;'>追加画像モード：保存先 {_sheet_name(annotator)}</div>",
        unsafe_allow_html=True,
    )
    if not _find_sheet_files(_sheet_name(annotator)):
        st.warning(f"追加画像用のシート「{_sheet_name(annotator)}」がまだありません。")
        if st.button(f"「{_sheet_name(annotator)}」を作成する", key="create_add_sheet_btn"):
            create_annotator_sheet(annotator)
            st.rerun()
        st.stop()

# ─── Quality での絞り込み ─────────────────────────────────────
# Poor（unusable）と判定した画像だけを見返せるようにする。ラベル定義を
# 変更したため、過去に poor を付けた画像の再判定に使う。
# 保存済みアノテーションから読むので annotator 確定後に置く。
try:
    _anns = _load_all_annotations(annotator)
except SheetNotFound:
    _anns = {}

_quality_of = {
    img: normalize_quality(a.get("quality"))
    for img, a in _anns.items()
}
_q_counts = Counter(_quality_of.get(n) for n in images if n in _quality_of)

quality_filter = st.sidebar.selectbox(
    "Quality filter",
    ["All"] + QUALITY_OPTS,
    key="quality_filter",
    format_func=lambda q: (
        f"All ({len(images)})" if q == "All" else f"{q} ({_q_counts.get(q, 0)})"
    ),
    help="保存済みの Quality で絞り込む。未保存の画像は All のときだけ表示される。",
)

if quality_filter != "All":
    _kept = [(n, i) for (n, i) in images_info if _quality_of.get(n) == quality_filter]
    if _kept:
        images_info = _kept
        images = [n for n, _ in images_info]
        image_ids = {n: fid for n, fid in images_info}
        total = len(images)
        st.sidebar.caption(f"Quality = {quality_filter}: {total} 枚")
    else:
        st.sidebar.warning(f"Quality = {quality_filter} の画像はありません。全件を表示します。")

if "idx" not in st.session_state:
    st.session_state.idx = 0

# 絞り込みを変えたときだけ、直前に見ていた画像を可能な限り維持する。
# 毎回やると Prev/Next で進めた idx を巻き戻してしまうので、
# フィルタの値が実際に変わった描画に限定する。
_filter_sig = (image_set, quality_filter)
if st.session_state.get("_filter_sig") != _filter_sig:
    _prev_img = st.session_state.get("_last_image")
    if _prev_img in images:
        st.session_state.idx = images.index(_prev_img)
    st.session_state["_filter_sig"] = _filter_sig

# 画像セット切替で件数が減ったとき、idx が範囲外にならないよう丸める
if st.session_state.idx > total - 1:
    st.session_state.idx = total - 1
if st.session_state.idx < 0:
    st.session_state.idx = 0

# No. ジャンプ欄は idx と同じ値を key で共有する（単一の真実）。
# idx を動かす箇所では jump_no も一緒に更新することで、番号欄と表示がズレない。
jump_key = "jump_no"
if jump_key not in st.session_state:
    st.session_state[jump_key] = st.session_state.idx + 1

def _go(delta):
    # idx を単一の真実にする（jump_key基準にすると、rerunを挟まない
    # idx変更＝Next incomplete等の後にズレて、Prevで1に戻る不具合が出るため）。
    new_idx = min(total - 1, max(0, st.session_state.idx + delta))
    st.session_state.idx = new_idx
    st.session_state[jump_key] = new_idx + 1

def _jump_changed():
    st.session_state.idx = st.session_state[jump_key] - 1

# idx が他の箇所（Save & Next / Next incomplete / 一覧クリック / 範囲丸め）で
# 変わっていたら、番号欄の表示を idx に合わせる（ウィジェット生成前なので安全）。
if st.session_state[jump_key] != st.session_state.idx + 1:
    st.session_state[jump_key] = st.session_state.idx + 1

col_p, col_n, col_jump = st.sidebar.columns([1, 1, 2])
col_p.button("◀ Prev", on_click=_go, args=(-1,))
col_n.button("Next ▶", on_click=_go, args=(1,))
col_jump.number_input(
    "No.", min_value=1, max_value=total,
    key=jump_key, label_visibility="collapsed", on_change=_jump_changed,
)

# Done set — keyed by annotator, refreshed on save or annotator change
done_key = f"done_set_{annotator}"
if done_key not in st.session_state:
    with st.spinner("Loading progress..."):
        st.session_state[done_key] = get_done_set(annotator)

def _next_incomplete():
    # コールバック内（ウィジェット生成前）でidxを更新する。
    # 番号欄との同期は次の描画の同期ブロックが行う（ここでjump_keyは触らない：
    # number_input生成後にkeyを書き換えるとStreamlitがエラーになるため）。
    for i in range(total):
        if images[i] not in st.session_state[done_key]:
            st.session_state.idx = i
            break

st.sidebar.button("⏭ Next incomplete", on_click=_next_incomplete)

idx = st.session_state.idx
current = images[idx]
# 絞り込みを切り替えたときに同じ画像へ戻れるよう、表示中の画像を覚えておく
st.session_state["_last_image"] = current
K = f"{current}__{annotator}__"

done_count = sum(1 for n in images if n in st.session_state[done_key])
status = "✅" if current in st.session_state[done_key] else "⬜"
_img_slot.markdown(f"{status} **{idx+1}/{total}** `{current}` (done: {done_count})")

# Show image from Drive (in sidebar — stays visible while scrolling right side)
try:
    img_bytes = download_image(image_ids[current])
    if is_added_image(current):
        _img_slot.markdown(
            "<div style='background:#d9480f;color:#fff;text-align:center;padding:3px;"
            "border-radius:6px;font-weight:700;'>追加画像（Caption生成）</div>",
            unsafe_allow_html=True,
        )
    _img_slot.image(img_bytes, use_container_width=True)
except Exception as e:
    _img_slot.error(f"Failed to load image: {e}")

# Load saved annotation (from session cache — no API call per image)
saved = load_annotation(current, annotator)

# ─── Mobile: 情報バーのみ（画像はサイドバー側の1枚を使う） ───
# 以前はここで同じ画像を base64 でHTMLに埋め込んでいたが、1描画あたり画像を
# 2重に保持する（base64は元データより約33%大きい）ためメモリを圧迫していた。
# 起動直後のクラッシュ対策として埋め込みを廃止する。
st.markdown(f"""
<div class="mobile-oct-image" id="mobile-oct-image">
    <div class="mobile-oct-info">{status} {idx+1}/{total} &mdash; {"【追加画像】" if is_added_image(current) else ""}{current} (done: {done_count})</div>
</div>
""", unsafe_allow_html=True)

# ─── Main area: annotation form (scrolls independently) ─────

# 入力はフォームにまとめる：チェックや選択を触っても再実行（Running）せず、
# 送信ボタン（Auto Generate / Save / Save & Next）を押したときだけまとめて処理する。
# 矛盾の解消・L2/L3の自動補正は、送信時に reconcile_annotation() で行う。
annot_form = st.form(key=f"{K}form", clear_on_submit=False)
def option_grid(title, size):
    """見出しと、その下に選択肢を並べる枠を作る。
    st.columns だと列数が固定で、画像を広げると選択肢の文字が「h…」のように切れるため、
    列数がパネルの幅に合わせて変わる枠にする（並べ方は冒頭のCSSの optgrid）。
    size: 短い選択肢だけなら "short"、長いものがあれば "long"（1列の最小幅が変わる）。
    """
    grid = st.container(key=f"optgrid_{size}_{title}")
    grid.markdown(f"**{title}**")
    return grid

def render_category(label, categories, prefix, saved_data):
    st.markdown(f"### {label}")
    data = {}
    grid = None
    for cat_name, cat_findings in categories.items():
        # "-2" は直前の "-1" の続きなので、見出しを付けずに同じ枠へ並べる。
        if not cat_name.endswith("-2"):
            st.markdown(
                "<hr style='margin:0.1rem 0; border:none; border-top:1px solid #ddd;'>",
                unsafe_allow_html=True,
            )
            grid = option_grid(cat_name.removesuffix("-1"), "short" if cat_name == "VRI" else "long")
        saved_cat = saved_data.get(cat_name, [])
        checked = []
        for fi, f in enumerate(cat_findings):
            if grid.checkbox(f, value=(f in saved_cat), key=f"{K}{prefix}_{cat_name}_{fi}"):
                checked.append(f)
        data[cat_name] = checked
    return data


saved_loc_findings = saved.get("L1_loc_findings", saved.get("L2_loc_findings", {}))
# 過去データ（fovea/extrafovea 別）はカテゴリ単位でマージして統合表示。
saved_unified = {}
for _loc_key, _loc_data in saved_loc_findings.items():
    if not isinstance(_loc_data, dict):
        continue
    for _cat, _finds in _loc_data.items():
        merged = saved_unified.setdefault(_cat, [])
        for _f in (_finds or []):
            # 旧名（serous PED など）で保存された値も現行のチェックボックスに復元する
            _f = normalize_finding(_f)
            if _f not in merged:
                merged.append(_f)

l2_opts = ["abnormal", "normal", "uncertain"]
mgmt_opts = ["no abnormality", "observation", "further exam", "treatment"]

# caption / L2 / L3 / negative は key付きウィジェットにして状態を保持する。
# key無しだと、Auto Generate後にSaveすると submit時に value= が古い保存値へ戻り、
# 生成したキャプションが保存されない不具合が出るため。
# ウィジェット生成前（ここ）に session_state を仕込むのは Streamlit で許可される。
cap_key   = f"{K}cap"
l2_key    = f"{K}l2"
mgmt_key  = f"{K}mgmt"
def _neg_key(i): return f"{K}neg_{i}"

# デフォルト値（保存済みデータ由来）
_saved_cap  = saved.get("caption", "")
_saved_l2v  = saved.get("L2", saved.get("L1"))
_saved_l2   = _saved_l2v if _saved_l2v in l2_opts else "normal"
_saved_mgmtv = saved.get("L3_mgmt", saved.get("L4_mgmt", "no abnormality"))
_saved_mgmt = _saved_mgmtv if _saved_mgmtv in mgmt_opts else "no abnormality"
_saved_neg  = saved.get("L1_neg", saved.get("L2_neg", NEG_FINDINGS))

# Auto Generate の整合結果（pending）があれば最優先で反映。
pending_key = f"{K}pending"
pending = st.session_state.pop(pending_key, None)
if pending:
    st.session_state[cap_key]  = pending.get("caption", _saved_cap)
    st.session_state[l2_key]   = pending.get("l2", _saved_l2)
    st.session_state[mgmt_key] = pending.get("mgmt", _saved_mgmt)
    _pneg = pending.get("neg", _saved_neg)
    for i, n in enumerate(NEG_FINDINGS):
        st.session_state[_neg_key(i)] = (n in _pneg)

# widget stateが無いときは保存値で初期化する。
# Streamlitは「前の描画で表示されなかったkey付きwidgetのstate」を破棄するため、
# 別画像へ移動して戻るとcap_key等が消える。その場合ここで保存値から復元する。
# 既に存在する（＝同じ画像で編集中）ときは setdefault が何もしないので入力は保持。
st.session_state.setdefault(cap_key, _saved_cap)
st.session_state.setdefault(l2_key, _saved_l2)
st.session_state.setdefault(mgmt_key, _saved_mgmt)
for i, n in enumerate(NEG_FINDINGS):
    st.session_state.setdefault(_neg_key(i), (n in _saved_neg))

# スキャン情報（B-scan / Location）の選択UIは廃止。
# ただし保存スキーマ・過去データ互換のため、変数は保存値（無ければ空）で保持する。
scan_type = saved.get("scan_type", "")
scan_loc = saved.get("scan_loc", "")

# ── 入力フォーム（送信するまで再実行しない） ──
loc_findings = {}
with annot_form:
    # 旧ラベル（good/fair/poor）で保存された値も現行ラベルに正規化して復元する
    saved_quality = normalize_quality(saved.get("quality"))
    quality = st.radio(
        "**Quality**", QUALITY_OPTS,
        index=QUALITY_OPTS.index(saved_quality),
        horizontal=True, key=f"{K}qual",
        help="Excellent: 網膜表層〜網膜色素上皮が明瞭で構造評価が可能／"
             "Acceptable: 一部に評価困難な領域があるが全体として構造評価可能／"
             "Poor: 大部分で評価困難で構造評価ができない（所見は生成されません）",
    )
    if quality == "Poor":
        st.caption(
            "⚠️ Poor では所見を出力せず、固定文 "
            f"“{CAPTION_UNUSABLE}” のみになります。"
        )

    st.markdown("---")

    # ── L1: Findings（部位なし統合） ──
    st.markdown('<div class="fovea-block">', unsafe_allow_html=True)
    loc_findings[UNIFIED_LOC_KEY] = render_category("Findings", FINDING_CATEGORIES, "unif", saved_unified)
    st.markdown('</div>', unsafe_allow_html=True)

    st.markdown("---")

    # Negative findings（フォーム内では常に表示。矛盾は送信時に自動解消）
    # key を付けない：Auto Generate の整合結果を value= で反映するため。
    neg_grid = option_grid("Negative", "short")
    neg_checked = []
    for i, n in enumerate(NEG_FINDINGS):
        if neg_grid.checkbox(n, key=_neg_key(i)):
            neg_checked.append(n)

    st.markdown("---")

    st.markdown("**L2. Abnormality**")
    l2 = st.radio("l2", l2_opts, key=l2_key,
                  horizontal=True, label_visibility="collapsed")

    st.markdown("**L3. Management**")
    mgmt = st.radio("l3", mgmt_opts, key=mgmt_key,
                    horizontal=True, label_visibility="collapsed")

    st.markdown("---")
    st.markdown("**Caption**")
    # Auto Generate はキャプションの上に単独で置く（押すと整合＋生成してキャプションに反映）
    do_generate = st.form_submit_button("Auto Generate", use_container_width=True)
    caption = st.text_area("Caption", key=cap_key,
                           height=300, label_visibility="collapsed")

    # 保存ボタン（キャプションの下）
    b_save, b_next = st.columns(2)
    do_save = b_save.form_submit_button("Save", type="primary", use_container_width=True)
    do_next = b_next.form_submit_button("Save & Next ▶", use_container_width=True)

# ── 送信後の処理（フォームの外）：整合を取ってから生成／保存 ──
def build_data(neg, l2v, mgmtv, cap):
    return {
        "scan_type": scan_type, "scan_loc": scan_loc, "quality": quality,
        "L1_loc_findings": loc_findings,
        "L2": l2v,
        "L1_neg": neg,
        "L3_mgmt": mgmtv,
        "caption": cap,
    }

if do_generate:
    # 陽性↔陰性の矛盾解消・L2/L3補正をしてからキャプション生成
    neg2, l2b, mgmt2, _ = reconcile_annotation(loc_findings, neg_checked, l2, mgmt)
    new_cap = generate_caption({
        "quality": quality, "L2": l2b,
        "L1_loc_findings": loc_findings, "L1_neg": neg2, "L3_mgmt": mgmt2,
    })
    # 整えた値は pending に保存し、次の描画でウィジェットの初期値として反映する。
    # （ウィジェットkeyを生成後に書き換えるとStreamlitがエラーになるため）
    st.session_state[pending_key] = {
        "caption": new_cap, "l2": l2b, "mgmt": mgmt2, "neg": neg2,
    }
    st.rerun()

if do_save or do_next:
    neg2, l2b, mgmt2, _ = reconcile_annotation(loc_findings, neg_checked, l2, mgmt)
    with st.spinner("Saving to Google Sheets..."):
        save_annotation(build_data(neg2, l2b, mgmt2, caption), current, annotator)
        st.session_state[done_key].add(current)
    if do_next:
        st.session_state.idx = min(total - 1, idx + 1)
        # jump_key はここでは触らない（widget生成後のため）。
        # st.rerun() 後の同期ブロックが番号欄を idx に合わせる。
    else:
        st.success("Saved")
    st.rerun()

# Scroll to top
st.html("<script>window.parent.document.querySelector('section.main').scrollTo(0,0);</script>")

# 先読みは2枚に戻す。
# download_image が表示用に縮小（1024px/JPEG、元の約1/10）してからキャッシュ
# するようになったため、2枚先読みしてもメモリ使用量は以前より遥かに小さい。
# Drive からの取得自体は1〜2秒かかるので、先読みしておくと切替が速くなる。
preload_nearby_images(idx, images_info, count=2)
