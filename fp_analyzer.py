"""FP Document Analyzer — embedded copy.

This is a direct copy of FPReceiptRouter/processor.py so FPBudget can
run the Analyzer pipeline (OCR → doc-type detection → auto-filing to
Dropbox) in-process, without an inter-service HTTP call.

Keep this file in sync with the FPReceiptRouter upstream. When logic
changes upstream, copy back to here (or pull upstream changes into
the standalone Analyzer from here). Low-frequency syncing is fine at
current scale; long-term we can extract to a shared pip package.

Exposed entry points used by FPBudget (see bottom of file):
  analyze_and_file_single(file_bytes, filename, project_name, user_name)
    → runs the batch pipeline for exactly one file, synchronously,
      and returns a result dict usable by docs_upload_post.
"""
# ── fp_analyzer.py ══════════════════════════════════════════════════════════

import os, re, io, logging, tempfile, uuid, hashlib
from PIL import Image
import veryfi
import dropbox
from dropbox.exceptions import ApiError

logging.basicConfig(
    level=logging.DEBUG,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(os.path.expanduser("~/fp_receipt_router.log")),
        logging.StreamHandler(),
    ]
)

try:
    import pillow_heif
    pillow_heif.register_heif_opener()
except ImportError:
    pass

log = logging.getLogger(__name__)

SUPPORTED_EXTS = {".jpg", ".jpeg", ".png", ".pdf", ".heic"}

# Document types → Dropbox folder (relative to project root)
# Per user 2026-04-29: each type gets its OWN clean subfolder so the
# downstream tooling (Actuals matching, AP view, COI tracking, PO →
# invoice 3-way recon) can pick up the right slice. Existing files in
# the legacy mixed folders ("CONTRACTS & INVOICES", "PROCESSED
# DOCUMENTS") are NOT moved — only new uploads land in the new
# structure.
# 2026-05-11 taxonomy collapse:
#   • Quote merged into Estimate (same doc semantically — vendor pricing
#     proposal before committing). Existing rows keyed 'quote' display
#     under the merged "Estimate / Quote" option via UI-side aliasing.
#   • SOW merged into Contract (SOW is a contract variant, not a pricing
#     estimate). Filed alongside contracts in CONTRACTS_SOWS; UI label
#     shows "Contract / SOW" with the underscored folder name on disk.
DOCUMENT_TYPES = {
    "receipt":         "01_ADMIN/PROCESSED DOCUMENTS/RECEIPTS",
    "invoice":         "01_ADMIN/PROCESSED DOCUMENTS/INVOICES",
    "estimate":        "01_ADMIN/PROCESSED DOCUMENTS/ESTIMATES",
    "contract":        "01_ADMIN/PROCESSED DOCUMENTS/CONTRACTS_SOWS",
    "purchase_order":  "01_ADMIN/PROCESSED DOCUMENTS/PURCHASE_ORDERS",
    "insurance":       "01_ADMIN/PROCESSED DOCUMENTS/INSURANCE_COIs",
    "tax_form":        "01_ADMIN/PROCESSED DOCUMENTS/TAX_FORMS",
    "payroll":         "01_ADMIN/PROCESSED DOCUMENTS/PAYROLL",
    # Timecards were in every UI type list but not here, so bulk Set type →
    # Timecard returned 400 and timecards filed into MISC with a DOC prefix
    # (DOCUMENTS_HANDOFF Phase 0, 2026-10-30).
    "timecard":        "01_ADMIN/PROCESSED DOCUMENTS/TIMECARDS",
    "legal":           "01_ADMIN/PROCESSED DOCUMENTS/LEGAL",
    # Releases live under their pre-production parent — not nested under
    # PROCESSED DOCUMENTS, since they belong to the talent / locations
    # workflow rather than admin paperwork.
    "release":         "02_PRE-PRODUCTION/TALENT_RELEASES",
    # Employee/Vendor supporting docs — DTRs (TX residency), IDs, W-9s,
    # and other personnel/vendor paperwork; attaches to a crew member.
    # (User 2026-05-29.)
    "employee_vendor_doc": "01_ADMIN/PROCESSED DOCUMENTS/EMPLOYEE_VENDOR_DOCS",
    "misc":            "01_ADMIN/PROCESSED DOCUMENTS/MISC",
}

# The ONE document-type picker list (Cleanup D, 2026-11-02): every type the
# analyzer files (DOCUMENT_TYPES' keys) with its display label, in picker
# order. Served to every template as DOC_TYPE_LABELS / window.__FP_DOC_TYPES
# (app.inject_globals): the Docs inbox, the document editor's Doc Type
# select, the phone upload page and the set-type validator all read it —
# never a hand copy (the copies had drifted: the phone page lacked timecard
# and employee_vendor_doc, the inbox fallback lacked timecard).
# tests/unit/test_one_rule.py pins keys == DOCUMENT_TYPES keys.
DOC_TYPE_LABELS = [
    ("receipt",             "Receipt"),
    ("invoice",             "Invoice"),
    ("estimate",            "Estimate / Quote"),
    ("purchase_order",      "Purchase Order (PO)"),
    ("contract",            "Contract / SOW"),
    ("insurance",           "Insurance / COI"),
    ("tax_form",            "Tax Form (W-9, W-8, 1099)"),
    ("payroll",             "Payroll"),
    ("timecard",            "Timecard"),
    ("legal",               "Legal"),
    ("release",             "Release (Talent / Location)"),
    ("employee_vendor_doc", "Employee/Vendor Doc (ID, DTR, onboarding)"),
    ("misc",                "Miscellaneous"),
]
# Legacy DocUpload.category values folded into the merged keys (2026-05-11
# taxonomy): rows tagged 'quote' / 'sow' display under Estimate / Contract.
DOC_TYPE_ALIASES = {"quote": "estimate", "sow": "contract"}

DOC_PREFIXES = {
    "receipt":         "RECEIPT",
    "invoice":         "INVOICE",
    "estimate":        "ESTIMATE",
    "contract":        "CONTRACT",
    "purchase_order":  "PO",
    "insurance":       "COI",
    "tax_form":        "TAX",
    "payroll":         "PAYROLL",
    "timecard":        "TIMECARD",
    "legal":           "LEGAL",
    "release":         "RELEASE",
    "employee_vendor_doc": "EMPDOC",
    "misc":            "DOC",
}

TOKEN_FIELDS = {
    "date":           lambda r: (r.get("date") or "Unknown").split(" ")[0].split("T")[0],
    "vendor":         lambda r: r.get("vendor", {}).get("name", "Unknown"),
    "total":          lambda r: f"{r['total']:.2f}" if r.get("total") is not None else "Unknown",
    "category":       lambda r: r.get("category", "Unknown"),
    "invoice_number": lambda r: r.get("invoice_number") or "Unknown",
    "po_number":      lambda r: r.get("purchase_order_number") or "Unknown",
}

DEFAULT_ORDER = ["date", "category", "vendor", "total"]
ORDER_BY_TYPE = {
    "invoice":        ["date", "vendor", "invoice_number", "total"],
    "contract":       ["date", "vendor"],
    "purchase_order": ["date", "vendor", "po_number", "total"],
    "tax_form":       ["date", "vendor"],   # tax forms = vendor onboarding; total irrelevant
    "estimate":       ["date", "vendor", "total"],
    "release":        ["date", "vendor"],   # talent / location name lives in vendor
    "insurance":      ["date", "vendor"],   # vendor = insured / certificate holder
    "employee_vendor_doc": ["date", "vendor"],   # person/vendor name; no amount
}

# In-memory stores (safe with --workers 1)
# _raw_pending: files prepared (temp files saved) but not yet Veryfi'd
# _pending:     fully analyzed items awaiting user confirmation
_raw_pending: dict[str, list] = {}
_pending:     dict[str, list] = {}


def safe(text):
    text = str(text or "Unknown").strip()
    text = re.sub(r'[<>:"/\\|?*&]', '', text)
    text = re.sub(r'\s+', '_', text)
    text = re.sub(r'_+', '_', text).strip('_')
    return text or "Unknown"


def _safe_filename(name):
    """Sanitize an arbitrary original filename into a single safe path segment,
    PRESERVING its extension. Strips path separators and reserved chars so a
    '/' or '\\' in a filename can't create surprise Dropbox subfolders.
    e.g. 'a/b<c>.JPG' → 'abc.JPG'  (stem sanitized via safe(), ext kept)."""
    stem, ext = os.path.splitext(str(name or ""))
    safe_stem = safe(stem)                       # 'Unknown' if empty
    safe_ext  = re.sub(r'[<>:"/\\|?*&\s]', '', ext)   # keep the dot + letters
    return f"{safe_stem}{safe_ext}"


def _item_true_ext(item):
    """The TRUE extension of the bytes archived for this item, so the filed
    copy is named with the real format (JPEG stays .jpg, not .pdf).

    Priority: the extension actually staged (staged_ext — for HEIC this is the
    transcoded '.jpg', which matches the bytes we file) → the staged path's
    extension → the original filename's extension → '.pdf' fallback."""
    ext = (item.get("staged_ext")
           or os.path.splitext(item.get("staged_path") or "")[1]
           or os.path.splitext(item.get("original_filename") or "")[1]
           or ".pdf")
    return ext.lower()


def extract_card_last4(vr):
    """Pull the last 4 digits of the card / bank account from a Veryfi
    response. Veryfi exposes payment data a few ways depending on the doc:
      • payment.card_number   — often already the last 4
      • payment.display_name  — e.g. "Visa ****1234"
      • top-level card_number / account_number / bank_* fields
    We scan the likely fields, strip non-digits, and return the last 4 (or
    None). Masked strings like "****1234" reduce to "1234". 2026-05-30."""
    if not vr:
        return None
    cands = []
    pay = vr.get("payment")
    if isinstance(pay, dict):
        cands += [pay.get("card_number"), pay.get("display_name"), pay.get("type")]
    cands += [vr.get("card_number"), vr.get("account_number"),
              vr.get("bank_account_number"), vr.get("account_number_masked")]
    for c in cands:
        if not c:
            continue
        digits = re.sub(r"\D", "", str(c))
        if len(digits) >= 4:
            return digits[-4:]
    return None


def build_name(vr, doc_type, order=None, ext=".pdf"):
    """Build the filed document's basename.

    `ext` is the TRUE file extension of the archived bytes (e.g. '.jpg' for a
    phone-photo receipt, '.png', '.pdf'). It is normalized to lowercase with a
    leading dot. Historically this hard-coded '.pdf' on EVERY filed doc, which
    mislabeled every JPEG/PNG phone photo — the file then wouldn't open in
    Dropbox/Finder. Callers MUST pass the real extension (derivable from the
    item's staged_ext / the source archive path). '.pdf' is only a last-resort
    default for callers that genuinely cannot know the format.
    """
    order = order or ORDER_BY_TYPE.get(doc_type, DEFAULT_ORDER)
    date_val = safe(TOKEN_FIELDS["date"](vr))
    rest = "_".join(
        safe(TOKEN_FIELDS.get(tok, lambda _: "Unknown")(vr))
        for tok in order if tok not in ("None", "date")
    ) or "untitled"
    prefix = DOC_PREFIXES.get(doc_type, "DOC")
    ext = (ext or ".pdf").lower()
    if not ext.startswith("."):
        ext = "." + ext
    # Date-first so Finder sorts chronologically: 2025-06-18_RECEIPT_Vendor_42.50.jpg
    return f"{date_val}_{prefix}_{rest}{ext}"


def to_ocr_bytes(file_storage):
    """Return (ocr_bytes, ocr_ext, original_bytes) for one upload.

    Per user 2026-04-29 (revised 2026-04-29): Veryfi accepts JPEG/PNG/PDF
    natively, so we now AVOID the Pillow RGB→PDF wrapper that was the
    primary OOM contributor on Render's 512 MB free tier (a 4032×3024
    iPhone JPEG inflated to ~36 MB of uncompressed RGB during Pillow
    save-as-PDF, multiplied by 8 concurrent gthread slots).

    New behavior:
      • .jpg/.jpeg/.png/.pdf → return original bytes UNTOUCHED (no Pillow).
      • .heic               → convert to JPEG (Pillow decode is unavoidable
                              here; we cap at 2400px first to keep peak
                              memory ~6–10 MB instead of ~36 MB).

    The PDF-wrapping path is gone entirely.
    """
    ext = os.path.splitext(file_storage.filename)[1].lower()
    original_bytes = file_storage.read()

    # Native-pass formats — Veryfi handles these directly. No Pillow.
    if ext in (".pdf", ".jpg", ".jpeg", ".png"):
        return original_bytes, ext, original_bytes

    # HEIC: must be transcoded; Veryfi has limited HEIC support.
    MAX_EDGE = 2400
    img = Image.open(io.BytesIO(original_bytes))
    if max(img.size) > MAX_EDGE:
        img.thumbnail((MAX_EDGE, MAX_EDGE), Image.LANCZOS)
    img = img.convert("RGB")
    buf = io.BytesIO()
    img.save(buf, "JPEG", quality=85, optimize=True)
    img.close()  # release Pillow's internal buffers eagerly
    return buf.getvalue(), ".jpg", original_bytes


# Backward-compat alias — some external callers may still import this name.
def to_pdf_bytes(file_storage):
    ocr_bytes, _ext, original_bytes = to_ocr_bytes(file_storage)
    return ocr_bytes, original_bytes


_VERYFI_CLIENT_CACHE = None


def get_veryfi_client():
    """Cached per worker — same rationale as get_dropbox_client (was a
    leak source on hot upload paths)."""
    global _VERYFI_CLIENT_CACHE
    if _VERYFI_CLIENT_CACHE is not None:
        return _VERYFI_CLIENT_CACHE
    _VERYFI_CLIENT_CACHE = veryfi.Client(
        client_id=os.getenv("VERYFI_CLIENT_ID"),
        client_secret=os.getenv("VERYFI_CLIENT_SECRET"),
        username=os.getenv("VERYFI_USERNAME"),
        api_key=os.getenv("VERYFI_API_KEY"),
    )
    return _VERYFI_CLIENT_CACHE


IGNORED_PREFIXES = ("_", "!", ".")


# ── Namespace-aware helpers (FPBudget integration) ──────────────────────────
# When DROPBOX_NAMESPACE_ID is set, FPBudget scopes all Dropbox calls to a
# shared-folder namespace whose root IS the operations folder (_FP OPERATIONS
# FOLDER). In that mode, prepending DROPBOX_OPERATIONS_PATH to every file
# path duplicates the Steven Pierce/ folder and drops files at the wrong
# spot. We therefore:
#   1. Scope the client via with_path_root(namespace_id) so paths resolve
#      against the shared-folder root instead of the user's personal root.
#   2. Return "" (empty) from _ops_prefix() when in namespace mode, so
#      path builders don't double-prefix.
_DBX_NAMESPACE_ID_ENV = os.getenv("DROPBOX_NAMESPACE_ID", "").strip()


def _ops_prefix() -> str:
    """Prefix to prepend to project folder names when building Dropbox paths.
    Empty string in namespace mode (paths relative to the namespace root);
    the env-configured operations path when running in user-root mode."""
    if _DBX_NAMESPACE_ID_ENV:
        return ""
    return os.getenv("DROPBOX_OPERATIONS_PATH", "").rstrip("/")


_DBX_CLIENT_CACHE = None
_VERYFI_CLIENT_CACHE = None

def get_dropbox_client():
    # Cache the client per worker. Each Dropbox SDK instance allocates an
    # HTTP session, OAuth2 refresh handler, and namespace path-root
    # wrapper. Per user 2026-04-29: rebuilding on every upload was a
    # significant memory contributor on Render free-tier workers.
    global _DBX_CLIENT_CACHE
    if _DBX_CLIENT_CACHE is not None:
        return _DBX_CLIENT_CACHE
    refresh_token = os.getenv("DROPBOX_REFRESH_TOKEN")
    app_key       = os.getenv("DROPBOX_APP_KEY")
    app_secret    = os.getenv("DROPBOX_APP_SECRET")
    if refresh_token and app_key and app_secret:
        dbx = dropbox.Dropbox(
            oauth2_refresh_token=refresh_token,
            app_key=app_key,
            app_secret=app_secret,
        )
    else:
        # Fallback to short-lived token
        token = (os.getenv("DROPBOX_ACCESS_TOKEN") or "").strip().replace("\n", "").replace(" ", "")
        dbx = dropbox.Dropbox(token)
    # Scope the client to the shared-folder namespace when configured so
    # paths resolve against that folder's root (not the user's personal root).
    if _DBX_NAMESPACE_ID_ENV:
        try:
            from dropbox.common import PathRoot
            dbx = dbx.with_path_root(PathRoot.namespace_id(_DBX_NAMESPACE_ID_ENV))
        except Exception as _e:
            log.error(f"Failed to apply namespace root {_DBX_NAMESPACE_ID_ENV}: {_e}")
    _DBX_CLIENT_CACHE = dbx
    return dbx


def list_projects():
    ops_path = _ops_prefix()
    try:
        dbx    = get_dropbox_client()
        result = dbx.files_list_folder(ops_path)
        names  = []
        while True:
            for entry in result.entries:
                if isinstance(entry, dropbox.files.FolderMetadata):
                    if not entry.name.startswith(IGNORED_PREFIXES):
                        names.append(entry.name)
            if not result.has_more:
                break
            result = dbx.files_list_folder_continue(result.cursor)
        return sorted(names)
    except Exception as e:
        log.error(f"Failed to list Dropbox projects: {e}")
        return []


def upload_to_dropbox(dbx, file_bytes, dropbox_path):
    try:
        meta = dbx.files_upload(
            file_bytes, dropbox_path,
            mode=dropbox.files.WriteMode.add,
            autorename=True,
        )
        return meta.path_display
    except ApiError as e:
        log.error(f"Dropbox upload failed for {dropbox_path}: {e}")
        raise


# ── Confidence scoring ────────────────────────────────────────────────────────

_PAID_PHRASES = ("card ending", "visa ending", "mastercard ending", "amex ending", "payment received",
                 "amount paid", "total paid", "paid in full", "paid with", "payment method: visa",
                 "payment method: mastercard", "payment method: amex", "charged to")


def paid_document_type(filename, ocr_text=''):
    """'receipt' / 'invoice' when a document that carries a PO number is
    really proof of payment, else None. Lensrentals and B&H print "PO #" on
    every receipt: 43 receipts (about $30,800) sat under Purchase Orders on
    Cliburn 2025, never offered as backup (2026-12-24)."""
    name = (filename or '').lower()
    if 'receipt' in name:
        return 'receipt'
    if 'invoice' in name:
        return 'invoice'
    text = (ocr_text or '').lower()
    return 'receipt' if any(p in text for p in _PAID_PHRASES) else None


def _infer_type(vr):
    """Infer document type from Veryfi fields when document_type is null.

    Per user 2026-04-29: extended to detect Purchase Orders and Tax
    Forms (W-9 / W-8 / 1099 / EIN-bearing forms) using OCR text
    keywords when the structured Veryfi fields are insufficient.
    """
    veryfi_type = (vr.get("document_type") or "").lower()

    # ── OCR-text override for Veryfi's known mis-classifications ──
    # Veryfi habitually labels estimates / quotes / SOWs as "invoice"
    # or "bill" because they look invoice-shaped (vendor + line items
    # + total). If the raw OCR text contains an unambiguous estimate /
    # quote / SOW phrase, that wins over Veryfi's structured field.
    # Run this BEFORE the structured-field accept so the override
    # actually catches.
    #
    # 2026-05-11: Quote keywords now route to 'estimate' (Quote merged
    # into Estimate). SOW keywords now route to 'contract' (SOW is a
    # contract variant, filed in CONTRACTS_SOWS).
    ocr_text_pre = (vr.get("ocr_text") or "").lower()
    sow_strong = (
        "scope of work", "statement of work", " sow ",
        "this is a sow", "sow #", "sow no", "sow number",
    )
    estimate_strong = (
        "this is an estimate", "estimate total", "estimate #",
        "estimate no", "estimate number",
        "not an invoice", "this is not an invoice",
    )
    quote_strong = (
        "quotation", "quote total", "quote #", "quote no",
        "quote number", "price quote", "this is a quote",
    )
    # SOW check FIRST — "scope of work" used to live in estimate_strong
    # and would mis-route SOW docs as estimates. Now they go to contract.
    if any(k in ocr_text_pre for k in sow_strong):
        return "contract", 0.92
    if any(k in ocr_text_pre for k in estimate_strong):
        return "estimate", 0.92
    if any(k in ocr_text_pre for k in quote_strong):
        return "estimate", 0.90
    # Standalone "estimate" word at the top of the doc (first 400 chars)
    # is a strong hint too — but only if Veryfi didn't confidently say
    # something else specific. The "first 400 chars" heuristic catches
    # documents whose header reads "ESTIMATE" without using a stronger
    # phrase.
    if "estimate" in ocr_text_pre[:400] and veryfi_type in ("", "bill", "invoice"):
        return "estimate", 0.85

    if veryfi_type in DOCUMENT_TYPES:
        return veryfi_type, 1.0

    # Map Veryfi's own labels to ours. 2026-05-11: quote/quotation now
    # route to 'estimate' (merged); sow/statement_of_work to 'contract'.
    veryfi_map = {
        "bill": "invoice", "expense": "receipt", "check": "receipt",
        "insurance": "insurance", "certificate_of_insurance": "insurance",
        "legal": "legal", "payroll": "payroll",
        "quote": "estimate", "quotation": "estimate",
        "purchase_order": "purchase_order", "po": "purchase_order",
        "estimate": "estimate", "proposal": "estimate",
        "contract": "contract", "agreement": "contract",
        "sow": "contract", "statement_of_work": "contract",
        "scope_of_work": "contract",
        "release": "release", "talent_release": "release",
        "w9": "tax_form", "w-9": "tax_form", "w8": "tax_form",
        "w-8": "tax_form", "1099": "tax_form", "tax_form": "tax_form",
    }
    if veryfi_type in veryfi_map:
        return veryfi_map[veryfi_type], 0.85

    # ── OCR-text keyword fallback for types Veryfi often misses ──
    # Tax forms and POs are usually structured templates, not financial
    # docs, so Veryfi may return blank fields. Scan the raw OCR text
    # for distinctive phrases.
    ocr_text = (vr.get("ocr_text") or "").lower()

    # Tax forms — W-9, W-8BEN(-E), 1099 variants
    tax_keywords = (
        "form w-9", "form w9", "request for taxpayer identification",
        "form w-8", "form w8", "form 1099", "1099-misc", "1099-nec",
        "1099-int", "1099-div", "substitute form w-9",
    )
    if any(k in ocr_text for k in tax_keywords):
        return "tax_form", 0.92  # high — these phrases are unambiguous

    # Purchase order — header text or explicit PO# field
    po_field = (vr.get("purchase_order_number") or "").strip()
    po_keywords = ("purchase order", "p.o. number", "p.o. no", "po number",
                   "po #", "p.o. #")
    if po_field or any(k in ocr_text for k in po_keywords):
        paid = paid_document_type('', ocr_text)
        if paid:
            return paid, 0.80
    if po_field:
        return "purchase_order", 0.88
    if any(k in ocr_text for k in po_keywords):
        # PO without a parsed number — still confident on the keyword,
        # but slightly lower since we couldn't extract the PO#.
        return "purchase_order", 0.78

    # SOW keywords (routed to contract — SOW is a contract variant)
    sow_keywords = ("scope of work", "statement of work", " sow ", "sow #")
    if any(k in ocr_text for k in sow_keywords):
        return "contract", 0.75
    # Estimate / Quote keywords (Quote merged into Estimate 2026-05-11)
    estimate_keywords = ("estimate",)
    quote_keywords    = ("quotation", "quote no", "quote #", "price quote")
    if any(k in ocr_text for k in estimate_keywords):
        return "estimate", 0.75
    if any(k in ocr_text for k in quote_keywords):
        return "estimate", 0.72

    # COI / Insurance keywords
    coi_keywords = (
        "certificate of insurance", "certificate of liability insurance",
        "additional insured", "general liability",
    )
    if any(k in ocr_text for k in coi_keywords):
        return "insurance", 0.85

    # Release form keywords
    release_keywords = (
        "talent release", "appearance release", "model release",
        "location release", "personal release",
    )
    if any(k in ocr_text for k in release_keywords):
        return "release", 0.85

    # Infer from field presence — the original receipt vs invoice fork
    has_due_date  = bool(vr.get("due_date"))
    has_bill_to   = bool((vr.get("bill_to") or {}).get("name"))
    has_total     = vr.get("total") is not None
    has_vendor    = bool((vr.get("vendor") or {}).get("name"))
    has_inv_num   = bool(vr.get("invoice_number"))

    if has_due_date or has_bill_to:
        return "invoice", 0.70
    if has_total and has_vendor and has_inv_num:
        return "invoice", 0.60
    if has_total and has_vendor:
        return "receipt", 0.55
    return None, 0.0


def assess_confidence(vr):
    """
    Returns (suggested_type, confidence, needs_review).
    confidence is 0.0–1.0.
    needs_review=True when user should confirm before filing.

    Auto-file gate (revised 2026-04-30): receipts and invoices require
    high overall confidence (which factors in vendor + total + date)
    AND Veryfi's own structured document_type. Tax forms, purchase
    orders, COIs, releases, and estimates often arrive with NO
    Veryfi-classified document_type — they're identified by OCR-text
    keywords. For those we trust a strong OCR-keyword inference (0.85+)
    + readable OCR even if the field-completeness score is low (a W-9
    has no total or date in the receipt sense).
    """
    ocr_score = (vr.get("meta") or {}).get("ocr_score", 0)

    has_vendor = bool((vr.get("vendor") or {}).get("name"))
    has_total  = vr.get("total") is not None
    has_date   = bool(vr.get("date"))
    field_score = sum([has_vendor, has_total, has_date]) / 3

    suggested_type, type_conf = _infer_type(vr)

    confidence = round((ocr_score * 0.4) + (field_score * 0.3) + (type_conf * 0.3), 3)
    veryfi_type = (vr.get("document_type") or "").lower()

    # Two paths to auto-file:
    #   (a) Veryfi's structured field returned a known type AND
    #       overall confidence >= 0.85
    #   (b) OCR-keyword inference is strong (type_conf >= 0.85) AND
    #       OCR was readable (ocr_score >= 0.4) — used for forms
    #       and structured non-receipt docs Veryfi often skips.
    veryfi_auth = (veryfi_type in DOCUMENT_TYPES) and confidence >= 0.85
    ocr_auth    = (suggested_type is not None and
                   type_conf >= 0.85 and
                   ocr_score >= 0.4)
    needs_review = not (suggested_type and (veryfi_auth or ocr_auth))

    log.debug(
        f"Confidence: ocr={ocr_score}, fields={field_score:.2f}, "
        f"type_conf={type_conf} → {suggested_type} @ {confidence} "
        f"({'REVIEW' if needs_review else 'AUTO'})"
    )
    return suggested_type, confidence, needs_review


# ── Phase 1a: Prepare (stage to Dropbox, no local PDF wrapping) ───────────────

# Permanent source-of-truth archive for every uploaded file. Per user
# 2026-04-30: this is mission-critical — even if processing fails, the
# original bytes MUST stay reachable.
#
# Lives INSIDE the project's PROCESSED DOCUMENTS folder so an admin
# browsing the project's Dropbox tree finds source + processed in the
# same place — no scattered top-level junk folders. Path scheme is
# human-browseable by date:
#
#   <project>/01_ADMIN/PROCESSED DOCUMENTS/_SOURCE_ARCHIVE/
#       <YYYY-MM>/<batch>/<original_filename>__<item_id><ext>
#
# Filing to the final processed location is a COPY (files_copy_v2), not
# a move — the archive copy is the source-of-truth and persists
# forever; the processed copy is the user-facing file.
_ARCHIVE_PARENT = "01_ADMIN/PROCESSED DOCUMENTS/_SOURCE_ARCHIVE"

# Legacy fallback used only when project_name isn't supplied (older
# callers). New uploads always go through the project-scoped path.
_LEGACY_STAGING_FOLDER = "_SOURCE_ARCHIVE"


def _safe_for_path(s: str, max_len: int = 60) -> str:
    """Filename-safe version of an arbitrary string for use inside a
    Dropbox path. Strips path separators and reserved chars."""
    if not s:
        return ""
    s = re.sub(r'[<>:"/\\|?*&]', '', s).strip()
    s = re.sub(r'\s+', '_', s)
    return s[:max_len].strip('_') or ""


def _staged_path(batch_token: str, item_id: str, ext: str,
                 original_filename: str = "",
                 project_name: str = "",
                 archive_base: str = "") -> str:
    """Build the Dropbox path where a file lives in the source archive.

    With project_name (the normal case for FPBudget):
      `{ops}/{project}/01_ADMIN/PROCESSED DOCUMENTS/_SOURCE_ARCHIVE/
       <YYYY-MM>/<batch>/<orig>__<id><ext>`

    Without project_name (legacy / standalone batch mode):
      `{ops}/_SOURCE_ARCHIVE/<YYYY-MM>/<batch>/<orig>__<id><ext>`

    With archive_base (DOCUMENTS_HANDOFF Phase 2 — a Payee-page upload has
    no project): that absolute Dropbox folder is the archive root, e.g.
      `{ops}/Crew Database/_SOURCE_ARCHIVE/<YYYY-MM>/<batch>/<orig>__<id><ext>`

    The processed copy is written via files_copy_v2 from this path on
    success; this path itself is never deleted by the app."""
    from datetime import datetime as _dt
    ops = _ops_prefix()
    bucket = _dt.utcnow().strftime("%Y-%m")
    safe_orig = _safe_for_path(os.path.splitext(original_filename or "")[0])
    fname = f"{safe_orig}__{item_id}{ext}" if safe_orig else f"{item_id}{ext}"
    if archive_base:
        base = archive_base.rstrip("/")
    elif project_name:
        base = f"{ops}/{project_name}/{_ARCHIVE_PARENT}" if ops else f"/{project_name}/{_ARCHIVE_PARENT}"
    else:
        base = f"{ops}/{_LEGACY_STAGING_FOLDER}" if ops else f"/{_LEGACY_STAGING_FOLDER}"
    return f"{base}/{bucket}/{batch_token}/{fname}"


def _stage_to_dropbox(dbx, ocr_bytes: bytes, dest_path: str) -> str:
    """Upload OCR-ready bytes to Dropbox staging. Returns the path used.
    autorename=False — collisions inside a batch are impossible (UUIDs)."""
    meta = dbx.files_upload(
        ocr_bytes, dest_path,
        mode=dropbox.files.WriteMode.overwrite,  # idempotent on retry
        autorename=False,
    )
    return meta.path_display


def prepare_files(file_storages, batch_token=None, project_name="",
                  archive_base=""):
    """
    Stage uploaded files directly to Dropbox into the project's source
    archive folder and record their staged paths. NO local temp PDFs,
    NO Pillow on the common formats — see to_ocr_bytes for memory
    rationale.

    `project_name` controls where the archive lives:
      • set: under `<project>/01_ADMIN/PROCESSED DOCUMENTS/_SOURCE_ARCHIVE/`
      • empty: under top-level `_SOURCE_ARCHIVE/` (legacy / standalone)

    Appends to an existing batch if batch_token is supplied.
    Returns (batch_token, total_prepared_so_far, error_items_this_call).
    Does NOT call Veryfi.
    """
    if batch_token is None:
        batch_token = str(uuid.uuid4())

    items = _raw_pending.setdefault(batch_token, [])
    errors_this_call = []
    dbx = None  # lazy-init only if we have something to stage

    for fs in file_storages:
        if not fs.filename:
            continue

        item = {
            "id":                str(uuid.uuid4()),
            "original_filename": fs.filename,
            "staged_path":       None,   # Dropbox path during OCR
            "staged_ext":        None,   # extension actually staged (may differ from original for HEIC)
            "original_source_path": None, # sibling archive of untouched original bytes (HEIC-transcode case)
            "pdf_path":          None,   # legacy; kept for compatibility, always None now
            "original_path":     None,   # legacy; kept for compatibility, always None now
            "file_hash":         None,
            "vr":                None,
            "suggested_type":    None,
            "confidence":        0.0,
            "needs_review":      True,
            "error":             None,
        }

        ext = os.path.splitext(fs.filename)[1].lower()
        if ext not in SUPPORTED_EXTS:
            item["error"] = f"Unsupported file type: {ext}"
            errors_this_call.append(item)
            items.append(item)
            continue

        try:
            ocr_bytes, ocr_ext, original_bytes = to_ocr_bytes(fs)
            # Hash the ORIGINAL (not the transcoded HEIC→JPEG) so cross-
            # session dedupe sees the user's actual file.
            item["file_hash"] = hashlib.sha256(original_bytes).hexdigest()
            # A transcode happened iff the OCR bytes differ from the original
            # (the HEIC branch). In that case we must ALSO preserve the
            # untouched ORIGINAL bytes as a sibling in the source archive
            # (owner policy: unaltered source files are always kept). Hold on
            # to them until after the JPEG is staged, then upload the sibling.
            _transcoded = ocr_bytes is not original_bytes
            if not _transcoded:
                del original_bytes  # same object; nothing extra to preserve

            if dbx is None:
                dbx = get_dropbox_client()
            dest_path = _staged_path(batch_token, item["id"], ocr_ext,
                                     original_filename=fs.filename,
                                     project_name=project_name,
                                     archive_base=archive_base)
            staged = _stage_to_dropbox(dbx, ocr_bytes, dest_path)
            del ocr_bytes  # bytes are now in Dropbox; release worker memory

            item["staged_path"] = staged
            item["staged_ext"]  = ocr_ext

            # Preserve the ORIGINAL (e.g. HEIC) bytes alongside the staged
            # JPEG — same basename, original extension. Fail-open: a failure
            # here logs and continues; it must never block the upload. The
            # JPEG (staged_path) remains what Veryfi OCRs and what reads use.
            if _transcoded:
                try:
                    orig_ext = os.path.splitext(fs.filename)[1].lower() or ext
                    orig_dest = _staged_path(batch_token, item["id"], orig_ext,
                                             original_filename=fs.filename,
                                             project_name=project_name,
                                             archive_base=archive_base)
                    orig_staged = _stage_to_dropbox(dbx, original_bytes, orig_dest)
                    item["original_source_path"] = orig_staged
                    log.info(f"Preserved original {fs.filename} → {orig_staged}")
                except Exception as _oe:
                    log.warning(
                        f"Could not preserve original bytes for {fs.filename}: {_oe}"
                    )
                finally:
                    del original_bytes

            items.append(item)
            log.info(f"Staged {fs.filename} → {staged}")
        except Exception as e:
            item["error"] = f"Staging error: {e}"
            log.error(f"Staging error for {fs.filename}: {e}", exc_info=True)
            errors_this_call.append(item)
            items.append(item)

    return batch_token, len(items), errors_this_call


# ── Duplicate detection ───────────────────────────────────────────────────────

def find_duplicate_groups(batch_token):
    """
    Returns a list of groups — each group is a list of 2+ items with the same
    file hash (identical content). Only looks at items already in _pending.
    """
    items = _pending.get(batch_token, [])
    by_hash = {}
    for item in items:
        h = item.get("file_hash")
        if h:
            by_hash.setdefault(h, []).append(item)
    return [group for group in by_hash.values() if len(group) > 1]


def remove_items_from_pending(batch_token, discard_ids):
    """Remove items by id from _pending[batch_token].

    NOTE: per user 2026-04-30 fail-safe policy, the Dropbox source
    archive (_SOURCE_ARCHIVE/) is NEVER auto-deleted from this
    function. The archive copy persists forever so a failed,
    abandoned, or duplicate upload can always be recovered. Only
    legacy local temp files are cleaned up (no-op after the staging
    refactor; kept for safety)."""
    items = _pending.get(batch_token, [])
    keep, discard = [], []
    for it in items:
        (discard if it["id"] in discard_ids else keep).append(it)
    for it in discard:
        for p in (it.get("pdf_path"), it.get("original_path")):
            if p and os.path.exists(p):
                try: os.unlink(p)
                except Exception: pass
    _pending[batch_token] = keep


# ── Classify-first routing (2026-06-01) ───────────────────────────────────────
# Veryfi has purpose-built models per document type. We used to force EVERY
# upload through the receipts/invoices extractor, which fabricates a vendor +
# total for non-financial docs (a driver's license came back as a "$12 invoice
# from texas"). Now we call /classify first and route to the right model.
#
# Map classify's document_type.value → (our DOCUMENT_TYPES category, route):
#   'financial' → receipts/invoices extractor (unchanged path; _infer_type still
#                 refines estimate/quote/SOW/PO/tax detection from OCR text, so
#                 we DON'T override the category for these).
#   'w9'        → dedicated W-9 extractor (legal name + EIN).
#   'other'     → OCR text only via the documents endpoint, but the financial
#                 fields are NOT trusted (suppressed) — categorise + send to
#                 review. IDs / driver's licenses / passports land here.
_CLASSIFY_ROUTE = {
    'receipt':           ('receipt',            'financial'),
    'invoice':           ('invoice',            'financial'),
    'purchase_order':    ('purchase_order',     'financial'),
    'credit_note':       ('misc',               'financial'),
    'remittance_advice': ('misc',               'financial'),
    'packing_slip':      ('misc',               'financial'),
    'w9':                ('tax_form',           'w9'),
    'w2':                ('tax_form',           'other'),
    'w8':                ('tax_form',           'other'),
    'check':             ('misc',               'other'),
    'statement':         ('misc',               'other'),
    'bank_statement':    ('misc',               'other'),
    'contract':          ('contract',           'other'),
    'business_card':     ('misc',               'other'),
    'other':             ('employee_vendor_doc', 'other'),
}
# Only route AWAY from the (safe, proven) financial path when classify is
# reasonably sure — a wrong "other" would needlessly strip a real receipt's
# vendor/total. Below this, default to financial = exactly today's behavior.
_CLASSIFY_MIN_SCORE = 0.60


def _normalize_w9(w9):
    """Map a Veryfi W-9 response into the common `vr` shape the rest of the
    pipeline expects (vendor.name / date / tax_id / ocr_text). We store the
    legal name + EIN; we deliberately do NOT surface the SSN (personal)."""
    w9 = w9 or {}
    name = (w9.get('business_name') or w9.get('name') or '').strip()
    return {
        'document_type': 'w9',
        'vendor':  {'name': name} if name else {},
        'total':   None,
        'date':    w9.get('signature_date') or '',
        'tax_id':  None,   # no TIN stored, EIN included (DOCUMENTS Phase 2)
        'ocr_text': w9.get('ocr_text') or '',
        'meta':    w9.get('meta') or {},
        '_veryfi_route': 'w9',
    }


# ── Phase 1b: Analyze ─────────────────────────────────────────────────────────
#
# OCR PROVIDER (owner 2026-10-19: "why are we using Veryfi? Just do
# Claude."): Claude reads the document directly (PDF/image via the
# Anthropic API the app already uses for matching/cleanup) and returns
# the SAME vr dict shape Veryfi did, so _infer_type / assess_confidence /
# filing / app ingestion are untouched. Veryfi stays as an automatic
# fallback only (and for docx/xlsx, which Claude OCR doesn't take).
# Cost: fractions of a cent per page on Haiku vs Veryfi's ~$0.16/doc
# on a $500/mo minimum.
_OCR_PROVIDER = (os.getenv('OCR_PROVIDER') or 'claude').strip().lower()
_CLAUDE_OCR_MODEL = (os.getenv('CLAUDE_OCR_MODEL')
                     or os.getenv('ANTHROPIC_MODEL')
                     or 'claude-haiku-4-5-20251001')
_CLAUDE_OCR_TIMEOUT_S = 90

_CLAUDE_OCR_SYSTEM = (
    "You are the document reader for a film-production finance app. You "
    "receive ONE business document (receipt, invoice, estimate/quote, "
    "purchase order, contract/SOW, W-9 or other tax form, certificate of "
    "insurance, talent/location release, payroll report, ID, or similar). "
    "Extract its structured fields faithfully:\n"
    "- Transcribe the document's full visible text into ocr_text (keep "
    "reading order; abbreviate only past ~15,000 characters).\n"
    "- NEVER invent a value — null anything not actually printed. A W-9 or "
    "release has no 'total'; do not fabricate one.\n"
    "- Dates as YYYY-MM-DD. Amounts as plain numbers in the document's own "
    "currency (set currency_code).\n"
    "- tax_id: EIN only (XX-XXXXXXX). NEVER return an SSN — if the taxpayer "
    "ID is an SSN, leave tax_id null.\n"
    "- document_type: pick the best fit from the enum; 'estimate' covers "
    "quotes/proposals, 'contract' covers SOWs/agreements, 'tax_form' covers "
    "W-9/W-8/1099/W-2, 'employee_vendor_doc' covers IDs/DTRs/personnel "
    "paperwork, 'misc' when nothing fits.\n"
    "- ocr_quality: how legible the source was (1.0 = crisp, 0.3 = barely "
    "readable). type_confidence: how sure you are of document_type."
)

_CLAUDE_OCR_TOOL = {
    "name": "extract_document",
    "description": "Return the structured contents of the document.",
    "input_schema": {
        "type": "object",
        "properties": {
            "document_type": {"type": ["string", "null"],
                              "enum": list(DOCUMENT_TYPES.keys()) + [None]},
            "type_confidence": {"type": "number", "description": "0.0-1.0"},
            "vendor_name": {"type": ["string", "null"],
                            "description": "Issuer/merchant/payee legal or trade name "
                                           "(for a W-9: the business or individual name)."},
            "vendor_address": {"type": ["string", "null"]},
            "vendor_phone": {"type": ["string", "null"]},
            "bill_to_name": {"type": ["string", "null"]},
            "total": {"type": ["number", "null"]},
            "subtotal": {"type": ["number", "null"]},
            "tax": {"type": ["number", "null"]},
            "tip": {"type": ["number", "null"]},
            "currency_code": {"type": ["string", "null"], "description": "ISO 4217, e.g. USD"},
            "date": {"type": ["string", "null"], "description": "YYYY-MM-DD"},
            "due_date": {"type": ["string", "null"], "description": "YYYY-MM-DD"},
            "invoice_number": {"type": ["string", "null"]},
            "purchase_order_number": {"type": ["string", "null"]},
            "tax_id": {"type": ["string", "null"], "description": "EIN only — never an SSN."},
            "card_last4": {"type": ["string", "null"],
                           "description": "Last 4 digits of the payment card, if printed."},
            "line_items": {"type": "array", "items": {
                "type": "object",
                "properties": {"description": {"type": "string"},
                               "total": {"type": ["number", "null"]}},
                "required": ["description"]}},
            "ocr_text": {"type": "string"},
            "ocr_quality": {"type": "number", "description": "0.0-1.0"},
        },
        "required": ["document_type", "type_confidence", "ocr_text", "ocr_quality"],
    },
}


def _claude_ocr_extract(content_blocks):
    """Pure Claude call: document/image/text blocks in → Veryfi-shaped vr
    dict out. Raises on failure (caller handles fallback)."""
    import anthropic
    key = os.getenv('ANTHROPIC_API_KEY')
    if not key:
        raise RuntimeError("ANTHROPIC_API_KEY not set")
    client = anthropic.Anthropic(api_key=key, timeout=_CLAUDE_OCR_TIMEOUT_S)
    msg = client.messages.create(
        model=_CLAUDE_OCR_MODEL,
        max_tokens=8000,
        system=_CLAUDE_OCR_SYSTEM,
        tools=[_CLAUDE_OCR_TOOL],
        tool_choice={"type": "tool", "name": "extract_document"},
        messages=[{"role": "user", "content":
                   content_blocks + [{"type": "text",
                                      "text": "Extract this document."}]}],
    )
    data = None
    for b in msg.content:
        if getattr(b, 'type', None) == 'tool_use':
            data = dict(b.input)
            break
    if data is None:
        raise ValueError("Claude returned no tool_use block")

    def _num(v):
        try:
            return float(v) if v is not None else None
        except (TypeError, ValueError):
            return None
    vendor = {}
    if data.get('vendor_name'):
        vendor = {"name": str(data['vendor_name'])[:200],
                  "address": data.get('vendor_address'),
                  "phone_number": data.get('vendor_phone')}
    li = []
    for x in (data.get('line_items') or [])[:200]:
        if isinstance(x, dict) and (x.get('description') or x.get('total') is not None):
            li.append({"description": str(x.get('description') or '')[:300],
                       "total": _num(x.get('total'))})
    vr = {
        "document_type": data.get('document_type'),
        "vendor": vendor,
        "bill_to": {"name": data['bill_to_name']} if data.get('bill_to_name') else {},
        "total": _num(data.get('total')),
        "subtotal": _num(data.get('subtotal')),
        "tax": _num(data.get('tax')),
        "tip": _num(data.get('tip')),
        "currency_code": data.get('currency_code'),
        "date": data.get('date') or '',
        "due_date": data.get('due_date'),
        "invoice_number": data.get('invoice_number'),
        "purchase_order_number": data.get('purchase_order_number'),
        # No tax identification number is stored anywhere in FPBudget
        # (DOCUMENTS_HANDOFF Phase 2): QuickBooks holds the TIN. The OCR
        # tool may still read one off the page; it is dropped here.
        "tax_id": None,
        "line_items": li,
        "payment": ({"card_number": str(data['card_last4'])[-4:]}
                    if data.get('card_last4') else {}),
        "ocr_text": str(data.get('ocr_text') or '')[:120000],
        "meta": {"ocr_score": max(0.0, min(1.0, _num(data.get('ocr_quality')) or 0.0)),
                 "type_score": max(0.0, min(1.0, _num(data.get('type_confidence')) or 0.0)),
                 "provider": "claude", "model": _CLAUDE_OCR_MODEL},
    }
    return vr


# Types Claude reads directly from a Dropbox temporary link.
_CLAUDE_URL_IMAGE_EXTS = {'.jpg', '.jpeg', '.png', '.webp', '.gif'}
# Types we convert to JPEG locally first (Claude doesn't take these raw).
_CLAUDE_CONVERT_EXTS = {'.heic', '.heif', '.tif', '.tiff', '.bmp'}
_CLAUDE_TEXT_EXTS = {'.txt', '.csv', '.eml'}


def _claude_blocks_for(item, dbx, link):
    """Content blocks for the staged file, or (None, reason) when Claude
    can't take this type (caller falls back to Veryfi)."""
    ext = os.path.splitext(item['staged_path'])[1].lower()
    if ext == '.pdf':
        return [{"type": "document", "source": {"type": "url", "url": link}}], None
    if ext in _CLAUDE_URL_IMAGE_EXTS:
        return [{"type": "image", "source": {"type": "url", "url": link}}], None
    if ext in _CLAUDE_CONVERT_EXTS:
        import base64, io
        _md, _resp = dbx.files_download(item['staged_path'])
        try:
            from PIL import Image
            try:
                import pillow_heif
                pillow_heif.register_heif_opener()
            except Exception:
                pass
            img = Image.open(io.BytesIO(_resp.content))
            img = img.convert('RGB')
            img.thumbnail((2000, 2000))
            buf = io.BytesIO()
            img.save(buf, format='JPEG', quality=85)
            b64 = base64.b64encode(buf.getvalue()).decode()
            return [{"type": "image", "source": {"type": "base64",
                                                 "media_type": "image/jpeg",
                                                 "data": b64}}], None
        except Exception as _cv:
            return None, f"image conversion failed ({ext}): {_cv}"
    if ext in _CLAUDE_TEXT_EXTS:
        _md, _resp = dbx.files_download(item['staged_path'])
        txt = _resp.content.decode('utf-8', errors='replace')[:60000]
        return [{"type": "text", "text": f"FILE CONTENT ({ext}):\n{txt}"}], None
    return None, f"type {ext} not supported by Claude OCR"


def _call_claude_ocr(item):
    """Claude counterpart of _call_veryfi: same item in/out contract."""
    if not item.get("staged_path"):
        item["error"] = "Claude OCR error: no staged Dropbox path"
        return item
    try:
        dbx = get_dropbox_client()
        link = dbx.files_get_temporary_link(item["staged_path"]).link
        blocks, why_not = _claude_blocks_for(item, dbx, link)
        if blocks is None:
            item["error"] = f"Claude OCR error: {why_not}"
            return item
        vr = _claude_ocr_extract(blocks)
        item["vr"] = vr
        suggested, confidence, needs_review = assess_confidence(vr)
        if suggested == 'purchase_order':
            suggested = paid_document_type(item.get('original_filename'), vr.get('ocr_text')) or suggested
        # Mirror the Veryfi classify-route behavior: non-spend paperwork is
        # always confirmed by a human before filing.
        if suggested in ('tax_form', 'contract', 'employee_vendor_doc',
                         'misc', 'legal'):
            needs_review = True
        item["suggested_type"] = suggested
        item["confidence"]     = confidence
        item["needs_review"]   = needs_review
        item["classify"] = {"value": vr.get("document_type"),
                            "score": (vr.get("meta") or {}).get("type_score")}
        log.info(f"Claude-OCR {item['original_filename']}: "
                 f"type={suggested} conf={confidence} "
                 f"({'REVIEW' if needs_review else 'AUTO'}) model={_CLAUDE_OCR_MODEL}")
        return item
    except Exception as e:
        item["error"] = f"Claude OCR error: {type(e).__name__}: {e}"
        log.error(f"Claude OCR failed for {item.get('original_filename')}: {e}",
                  exc_info=True)
        return item


def _call_ocr(item):
    """Provider switch + automatic fallback. OCR_PROVIDER env picks the
    primary ('claude' is the default since 2026-10-19; 'veryfi' restores
    the old behavior). Whichever primary fails, the other gets a shot —
    so a Claude outage falls back to Veryfi (if its quota allows) and a
    Veryfi outage (like the Oct 8 scan-limit) falls back to Claude."""
    _has_veryfi = bool((os.getenv('VERYFI_CLIENT_ID') and os.getenv('VERYFI_API_KEY'))
                       or os.getenv('VERYFI_USERNAME'))
    _has_claude = bool(os.getenv('ANTHROPIC_API_KEY'))
    if _OCR_PROVIDER == 'veryfi':
        _call_veryfi(item)
        if item.get("error") and _has_claude:
            _pe = item["error"]
            item["error"] = None
            _call_claude_ocr(item)
            if item.get("error"):
                item["error"] = f"{_pe} | Claude fallback: {item['error']}"
            else:
                log.info(f"[ocr] Veryfi failed, Claude fallback succeeded "
                         f"for {item.get('original_filename')}")
        return item
    _call_claude_ocr(item)
    if item.get("error") and _has_veryfi and not _veryfi_quota_blocked():
        _pe = item["error"]
        item["error"] = None
        _call_veryfi(item)
        if item.get("error"):
            item["error"] = f"{_pe} | Veryfi fallback: {item['error']}"
        else:
            log.info(f"[ocr] Claude failed, Veryfi fallback succeeded "
                     f"for {item.get('original_filename')}")
    return item


# ── Veryfi quota circuit breaker ─────────────────────────────────────────
# Marker file on the shared /tmp filesystem so ALL gunicorn workers back
# off together (same cross-worker pattern as the /admin/errors ring).
_VERYFI_QUOTA_MARKER = "/tmp/fpb-veryfi-quota-hit"
_VERYFI_QUOTA_COOLDOWN_S = 30 * 60


def _veryfi_quota_blocked():
    try:
        import time as _t
        age = _t.time() - os.path.getmtime(_VERYFI_QUOTA_MARKER)
        return age < _VERYFI_QUOTA_COOLDOWN_S
    except OSError:
        return False     # no marker → not blocked


def _veryfi_quota_trip():
    try:
        with open(_VERYFI_QUOTA_MARKER, 'w') as f:
            f.write(str(os.getpid()))
    except OSError:
        pass


def _veryfi_quota_clear():
    try:
        os.unlink(_VERYFI_QUOTA_MARKER)
    except OSError:
        pass


def veryfi_boxes_enabled():
    """Position data is on unless VERYFI_BOUNDING_BOXES=0."""
    return (os.environ.get('VERYFI_BOUNDING_BOXES', '1').strip().lower()
            not in ('0', 'false', 'no', 'off'))


_BOX_KEYS = ('bounding_box', 'bounding_region')


def flatten_boxes(vr):
    """Put a scanner answer back into its plain shape and keep the boxes
    aside. Wherever a field came back as {"value": …, "bounding_box": …}
    the value takes its place and the box is recorded under
    vr['_boxes'][<dotted path>] (e.g. 'total', 'date', 'vendor.name').
    An answer with no such objects is returned unchanged."""
    if not isinstance(vr, dict):
        return vr
    boxes = {}

    def walk(node, path):
        if isinstance(node, dict):
            if 'value' in node and any(k in node for k in _BOX_KEYS):
                box = {k: node[k] for k in _BOX_KEYS if node.get(k)}
                if box and path:
                    boxes[path] = box
                return walk(node['value'], path)
            return {k: walk(v, f"{path}.{k}" if path else str(k)) for k, v in node.items()}
        if isinstance(node, list):
            return [walk(v, f"{path}[{i}]") for i, v in enumerate(node)]
        return node

    try:
        out = walk(vr, '')
    except Exception:
        return vr
    # Boxes delivered beside a plain value ("total_bounding_box": [...]).
    for k in list(out.keys()):
        for suf in ('_bounding_box', '_bounding_region'):
            if k.endswith(suf) and out.get(k):
                boxes.setdefault(k[:-len(suf)], {})[suf[1:]] = out[k]
    if boxes:
        prior = out.get('_boxes') if isinstance(out.get('_boxes'), dict) else {}
        out['_boxes'] = {**prior, **boxes}
    return out


def _call_veryfi(item):
    """OCR a staged item via Veryfi's URL endpoint.

    Memory-saving rationale (2026-04-29): we hand Veryfi a Dropbox
    temporary link instead of streaming bytes from the worker. Veryfi's
    servers fetch the file directly, so the worker holds only the JSON
    response (a few KB). Combined with prepare_files no longer running
    Pillow, peak per-file memory drops from ~30-60 MB to ~5 MB.

    Retries once on transient connection errors (stale-cached HTTPS
    socket on first call after a warm-boot)."""
    import time as _time

    if not item.get("staged_path"):
        # Legacy path — shouldn't happen after the refactor, but guard.
        item["error"] = "Veryfi error: no staged Dropbox path"
        log.error(f"_call_veryfi: missing staged_path for {item.get('original_filename')}")
        return item

    # Quota circuit breaker (found live 2026-10-19: the account's scan limit
    # was exhausted and the retry machinery — 10-minute inbox sweeps + the
    # re-OCR worker — kept hammering Veryfi, 2,000+ attempts in 3 days).
    # After a scan-limit 403 we fail fast for 30 minutes instead of calling
    # the API per file; any successful scan clears the marker, so service
    # resumes by itself within half an hour of the plan being topped up.
    if _veryfi_quota_blocked():
        item["error"] = ("Veryfi error: scan limit reached (account quota) — "
                         "paused for 30 min; will retry automatically")
        return item

    last_err = None
    for attempt in (1, 2):
        try:
            # On retry, force fresh clients (kill any dead-socket caches).
            if attempt == 2:
                global _VERYFI_CLIENT_CACHE, _DBX_CLIENT_CACHE
                try:
                    _VERYFI_CLIENT_CACHE = None
                    _DBX_CLIENT_CACHE    = None
                except Exception:
                    pass

            dbx = get_dropbox_client()
            # 4-hour signed URL — plenty for an OCR call.
            link = dbx.files_get_temporary_link(item["staged_path"]).link

            vc = get_veryfi_client()

            # ── Step 1: classify (gatekeeper). FAIL-OPEN — any hiccup leaves
            # cls_value=None → route='financial' → exactly today's behavior.
            cls_value, cls_score = None, 0.0
            try:
                cres = vc.classify_document_url(file_url=link)
                _dt = (cres or {}).get("document_type") or {}
                cls_value = ((_dt.get("value") or "").lower() or None)
                cls_score = float(_dt.get("score") or 0)
            except Exception as _ce:
                log.warning(f"[classify] failed for {item['original_filename']}: {_ce}")

            category_override, route = None, 'financial'
            if (cls_value and cls_score >= _CLASSIFY_MIN_SCORE
                    and cls_value in _CLASSIFY_ROUTE):
                category_override, route = _CLASSIFY_ROUTE[cls_value]

            # ── Step 2: extract with the model that fits the route.
            vr, w9_ok = None, False
            if route == 'w9':
                try:
                    vr = _normalize_w9(vc.process_w9_document_url(file_url=link))
                    w9_ok = True
                except Exception as _we:
                    log.warning(f"[w9] extract failed for {item['original_filename']}, "
                                f"falling back to documents: {_we}")
                    vr = None
            if vr is None:
                # 'financial' and 'other' both OCR via the documents endpoint;
                # 'other' simply won't trust the financial fields (next step).
                # Position data (2026-12-04): ask where each field sits on
                # the page so the review pop-up can jump to vendor / amount
                # / date. Fail-open: the retry drops it, and the answer is
                # put back into its plain shape (flatten_boxes) so nothing
                # downstream sees a different response.
                _extra = ({"bounding_boxes": True}
                          if attempt == 1 and veryfi_boxes_enabled() else {})
                vr = flatten_boxes(vc.process_document_url(
                    file_url=link,
                    delete_after_processing=True,
                    **_extra,
                ))

            # ── Step 3: for non-financial docs, drop the receipt model's
            # fabricated vendor/total so an ID isn't a "$12 invoice". Keep
            # ocr_text for future blueprint extraction.
            suppress_financial = (route == 'other') or (route == 'w9' and not w9_ok)
            if suppress_financial:
                for _k in ('total', 'invoice_number', 'purchase_order_number'):
                    if _k in vr:
                        vr[_k] = None
                vr['vendor'] = {}
                vr['payment'] = {}

            _veryfi_quota_clear()
            item["vr"] = vr
            suggested, confidence, needs_review = assess_confidence(vr)
            if suggested == 'purchase_order':
                suggested = paid_document_type(item.get('original_filename'), vr.get('ocr_text')) or suggested
            # Classification is authoritative for NON-financial docs (it unlocks
            # types the receipts heuristics can't see). For financial docs we
            # keep _infer_type's richer estimate/quote/SOW/PO/tax detection.
            if category_override and route != 'financial':
                suggested    = category_override
                confidence   = max(confidence, cls_score)
                needs_review = True   # always confirm non-spend docs
            item["suggested_type"] = suggested
            item["confidence"]     = confidence
            item["needs_review"]   = needs_review
            item["classify"]       = ({"value": cls_value, "score": cls_score}
                                      if cls_value else None)
            log.info(
                f"Analyzed {item['original_filename']}: classify={cls_value}"
                f"@{cls_score:.2f} route={route} → type={suggested}, "
                f"confidence={confidence}, needs_review={needs_review}"
                + (f" (retry {attempt})" if attempt > 1 else "")
            )
            return item
        except Exception as e:
            last_err = e
            msg = str(e).lower()
            transient = (
                isinstance(e, (ConnectionResetError, ConnectionError))
                or "connection reset" in msg
                or "protocolerror" in msg
                or "remote end closed" in msg
                or "broken pipe" in msg
                or "timed out" in msg
            )
            if attempt == 1 and transient:
                log.warning(
                    f"Veryfi transient error for {item['original_filename']}: {e} — retrying"
                )
                _time.sleep(0.8)
                continue
            break
    _lmsg = str(last_err).lower()
    if 'scan limit' in _lmsg or ('403' in _lmsg and 'limit' in _lmsg):
        _veryfi_quota_trip()
        log.error(f"[veryfi-quota] scan limit hit — pausing OCR attempts 30 min "
                  f"(file: {item['original_filename']})")
    item["error"] = f"Veryfi error: {last_err}"
    log.error(f"Veryfi error for {item['original_filename']}: {last_err}", exc_info=True)
    return item


def run_analysis(batch_token):
    """
    Run Veryfi sequentially on all prepared items for a batch.
    One file at a time prevents OOM on Render's 512 MB free tier.
    Moves results from _raw_pending → _pending.
    Returns list of analyzed items.
    """
    items   = _raw_pending.pop(batch_token, [])
    ready   = [it for it in items if it.get("staged_path") and not it.get("error")]
    errored = [it for it in items if it.get("error") or not it.get("staged_path")]

    for it in ready:
        _call_ocr(it)

    id_order = {it["id"]: idx for idx, it in enumerate(items)}
    result   = sorted(ready + errored, key=lambda it: id_order[it["id"]])
    _pending[batch_token] = result
    return result


def analyze_files(file_storages):
    """Single-shot wrapper: prepare + analyze in one call (used by legacy routes)."""
    batch_token, _, _ = prepare_files(file_storages)
    items = run_analysis(batch_token)
    return batch_token, items


# ── Auto-filing helpers ───────────────────────────────────────────────────────

# Stores results for items that were auto-filed (duplicates + high-confidence)
# before the user reaches the review screen.
_auto_results: dict[str, list] = {}


def _build_result_skeleton(item):
    return {
        "original_filename": item["original_filename"],
        "success":           False,
        "filename":          item["original_filename"],
        "dest_path":         None,
        "duplicate":         False,
        "error":             item.get("error"),
        "confidence":        item["confidence"],
        "suggested_type":    item["suggested_type"],
        "auto_filed":        False,
        "file_hash":         item.get("file_hash"),
    }


def _file_item(item, dest_path, _unused, dbx):
    """Copy the source-archived file to its final processed location.

    Per user 2026-04-30 (mission-critical fail-safe): the archive copy
    in _SOURCE_ARCHIVE/ is preserved forever as the source of truth.
    We use files_copy_v2 (not files_move_v2) so the archive stays
    reachable even after the processed file is renamed, deleted, or
    its containing folder reorganized.

    No bytes flow through the worker — this is a server-side copy.
    Returns (success, actual_path, error). On collision the destination
    is autorenamed; that final name comes back via meta.path_display.
    The source `staged_path` is intentionally NOT cleared on success so
    the DocUpload row keeps a hard pointer to the source archive.
    """
    src = item.get("staged_path")
    if not src:
        return False, None, "Internal error: no source archive path"
    try:
        meta = dbx.files_copy_v2(
            src, dest_path,
            autorename=True,
            allow_ownership_transfer=False,
        )
        actual_path = meta.metadata.path_display
        return True, actual_path, None
    except Exception as e:
        return False, None, f"Dropbox error: {e}"
    finally:
        # Legacy temp-file cleanup (no-op after refactor; kept for safety).
        for p in (item.get("pdf_path"), item.get("original_path")):
            if p and os.path.exists(p):
                try: os.unlink(p)
                except Exception: pass


def handle_duplicates_auto(batch_token, project_name, user_name):
    """
    For each duplicate group in the batch, keep only the first copy; move
    the rest to Processed Documents/Duplicate/ in Dropbox.
    Returns number of duplicates filed.
    """
    groups = find_duplicate_groups(batch_token)
    if not groups:
        return 0

    dbx          = get_dropbox_client()
    ops          = _ops_prefix()
    discard_ids  = set()
    dup_results  = []

    for group in groups:
        for item in group[1:]:           # keep group[0], discard the rest
            discard_ids.add(item["id"])
            result = _build_result_skeleton(item)
            result["duplicate"] = True
            dup_dest = (
                f"{ops}/{project_name}/01_ADMIN/PROCESSED DOCUMENTS"
                f"/Duplicate/{_safe_filename(item['original_filename'])}"
            )
            ok, path, err = _file_item(item, dup_dest, dup_dest, dbx)
            result["success"]   = ok
            result["dest_path"] = path
            result["error"]     = err
            if ok:
                log.info(f"Moved duplicate {item['original_filename']} → Duplicate folder")
            else:
                log.warning(f"Could not file duplicate {item['original_filename']}: {err}")
            dup_results.append(result)

    if dup_results:
        _auto_results.setdefault(batch_token, []).extend(dup_results)
    remove_items_from_pending(batch_token, discard_ids)
    return len(discard_ids)


def mark_known_dupes(batch_token, known_hashes, project_name, user_name):
    """
    Given a set of file_hash strings already in the filed-document store,
    auto-move matching pending items to the Duplicate folder.
    Returns count of items moved.
    """
    if not known_hashes:
        return 0
    items = _pending.get(batch_token, [])
    discard_ids = set()
    dup_results = []
    dbx = get_dropbox_client()
    ops = _ops_prefix()

    for item in items:
        if item.get("file_hash") not in known_hashes:
            continue
        discard_ids.add(item["id"])
        result = _build_result_skeleton(item)
        result["duplicate"] = True
        dup_dest = (
            f"{ops}/{project_name}/01_ADMIN/PROCESSED DOCUMENTS"
            f"/Duplicate/{_safe_filename(item['original_filename'])}"
        )
        ok, path, err = _file_item(item, dup_dest, dup_dest, dbx)
        result["success"]   = ok
        result["dest_path"] = path
        result["error"]     = err
        if ok:
            log.info(f"Cross-session duplicate {item['original_filename']} → Duplicate folder")
        else:
            log.warning(f"Could not move cross-session dup {item['original_filename']}: {err}")
        dup_results.append(result)

    if dup_results:
        _auto_results.setdefault(batch_token, []).extend(dup_results)
    remove_items_from_pending(batch_token, discard_ids)
    return len(discard_ids)


def auto_file_high_confidence(batch_token, project_name, user_name,
                              dest_folder=None):
    """
    File all items whose needs_review=False directly to Dropbox without review.
    Returns number of items filed.

    dest_folder (DOCUMENTS_HANDOFF Phase 2): an absolute Dropbox folder that
    REPLACES the project / type / uploader layout — used by Payee-page
    uploads, which have no project and file straight into
    `<OPS>/Crew Database/<Payee>/<Year>/`. A literal `{year}` in it is
    filled from the document's OCR date (else the upload year).
    """
    items     = _pending.get(batch_token, [])
    auto_ids  = {
        it["id"] for it in items
        if not it.get("needs_review") and not it.get("error") and it.get("vr")
    }
    if not auto_ids:
        return 0

    dbx        = get_dropbox_client()
    ops        = _ops_prefix()
    auto_res   = []
    remove_ids = set()

    for item in items:
        if item["id"] not in auto_ids:
            continue
        remove_ids.add(item["id"])
        result   = _build_result_skeleton(item)
        result["auto_filed"] = True

        doc_type = item["suggested_type"] or "receipt"
        folder   = DOCUMENT_TYPES.get(doc_type, "01_ADMIN/RECEIPTS FOLDER")
        new_name = build_name(item["vr"], doc_type, ext=_item_true_ext(item))
        base     = f"{ops}/{project_name}/{folder}"

        # Option B filing — every doc under user; vendor docs get
        # an extra vendor subfolder. Mirrors the layout used by
        # file_confirmed below.
        user_folder = safe(user_name)
        if dest_folder:
            _year = ((item["vr"].get("date") or "")[:4] or "").strip()
            if not (_year.isdigit() and len(_year) == 4):
                from datetime import datetime as _dt_y
                _year = str(_dt_y.utcnow().year)
            processed_path = f"{dest_folder.rstrip('/').replace('{year}', _year)}/{new_name}"
        elif doc_type in ("invoice", "contract", "purchase_order", "insurance"):
            vendor_folder  = safe((item["vr"].get("vendor") or {}).get("name") or "Unknown_Vendor")
            processed_path = f"{base}/{user_folder}/{vendor_folder}/{new_name}"
        else:
            processed_path = f"{base}/{user_folder}/{new_name}"

        ok, path, err = _file_item(item, processed_path, processed_path, dbx)
        actual_name        = os.path.basename(path) if path else new_name
        result["success"]  = ok
        result["filename"] = actual_name if ok else item["original_filename"]
        result["dest_path"]= path
        result["error"]    = err
        result["duplicate"]= ok and (actual_name != new_name)
        if ok:
            log.info(f"Auto-filed {item['original_filename']} → {path}")
        else:
            log.error(f"Auto-file error {item['original_filename']}: {err}")
        auto_res.append(result)

    if auto_res:
        _auto_results.setdefault(batch_token, []).extend(auto_res)
    remove_items_from_pending(batch_token, remove_ids)
    return len(remove_ids)


def has_review_items(batch_token):
    """True if any items still need manual review."""
    return any(
        it.get("needs_review") and not it.get("error")
        for it in _pending.get(batch_token, [])
    )


def flush_auto_results(batch_token):
    """Return all auto-filed results for a batch, clearing pending + auto state."""
    _pending.pop(batch_token, None)
    return _auto_results.pop(batch_token, [])


# ── Phase 2: File to Dropbox ──────────────────────────────────────────────────

def file_confirmed(batch_token, confirmations, project_name, user_name):
    """
    confirmations: dict of {item_id: doc_type}
    Files each pending item to Dropbox using the confirmed type.
    Cleans up temp files. Returns list of result dicts (including any auto-filed).
    """
    items   = _pending.pop(batch_token, [])
    dbx     = get_dropbox_client()
    ops     = _ops_prefix()
    results = []

    for item in items:
        result = {
            "original_filename": item["original_filename"],
            "success":           False,
            "filename":          item["original_filename"],
            "dest_path":         None,
            "duplicate":         False,
            "error":             item.get("error"),
            "confidence":        item["confidence"],
            "suggested_type":    item["suggested_type"],
            "file_hash":         item.get("file_hash"),
        }

        # Cleanup: legacy local temp files only. The Dropbox source
        # archive (staged_path) is preserved forever per the fail-safe
        # policy (2026-04-30) — a failed item still has its bytes in
        # _SOURCE_ARCHIVE/ for recovery / audit / re-processing.
        def cleanup(it=item):
            for p in (it.get("pdf_path"), it.get("original_path")):
                if p and os.path.exists(p):
                    try: os.unlink(p)
                    except Exception: pass

        if item.get("error") or item.get("vr") is None:
            cleanup()
            results.append(result)
            continue

        doc_type  = confirmations.get(item["id"], item["suggested_type"]) or "receipt"
        folder    = DOCUMENT_TYPES.get(doc_type, "01_ADMIN/RECEIPTS FOLDER")
        new_name  = build_name(item["vr"], doc_type, ext=_item_true_ext(item))
        base      = f"{ops}/{project_name}/{folder}"

        # Option B filing per user 2026-04-29: every doc lives under
        # the uploader's user folder. Vendor-relationship docs
        # (invoice / contract / purchase_order / insurance) get an
        # ADDITIONAL vendor subfolder under the user — preserves both
        # "who uploaded it" and "which vendor" navigation.
        user_folder = safe(user_name)
        if doc_type in ("invoice", "contract", "purchase_order", "insurance"):
            vendor_folder  = safe((item["vr"].get("vendor") or {}).get("name") or "Unknown_Vendor")
            processed_path = f"{base}/{user_folder}/{vendor_folder}/{new_name}"
        else:
            processed_path = f"{base}/{user_folder}/{new_name}"

        # Move (no re-upload) from staged path → final processed path.
        ok, actual_path, err = _file_item(item, processed_path, processed_path, dbx)
        if ok:
            actual_name = os.path.basename(actual_path) if actual_path else new_name
            result["success"]   = True
            result["filename"]  = actual_name
            result["dest_path"] = actual_path
            result["duplicate"] = actual_name != new_name
            log.info(f"Filed {item['original_filename']} → {actual_path}")
        else:
            result["error"] = err
            log.error(f"Dropbox error for {item['original_filename']}: {err}")
            cleanup()

        results.append(result)

    # Prepend any items that were auto-filed before review (high-confidence + duplicates)
    prior = _auto_results.pop(batch_token, [])
    return prior + results


# ═══════════════════════════════════════════════════════════════════════════
# ── FPBudget integration: single-file synchronous wrapper ──────────────────
# ═══════════════════════════════════════════════════════════════════════════
#
# The Analyzer's batch pipeline (prepare_files → run_analysis → auto_file_*)
# is designed for a browser-driven flow: user drops multiple files, a batch
# token threads through, a review UI opens for low-confidence items.
#
# FPBudget uploads come one file at a time from the /docs/<pid>/upload
# endpoint and we want a synchronous result (filed or needs_review) that
# fits on the existing DocUpload row. This wrapper runs the batch pipeline
# for exactly one file and returns a plain dict.

class _InMemoryFileStorage:
    """Minimal duck-type that mimics werkzeug FileStorage well enough for
    prepare_files → to_pdf_bytes. We only need `.filename`, `.read()`, and
    `.seek()`."""
    def __init__(self, data: bytes, filename: str):
        self._buf = io.BytesIO(data)
        self.filename = filename

    def read(self, *a, **kw):
        return self._buf.read(*a, **kw)

    def seek(self, *a, **kw):
        return self._buf.seek(*a, **kw)

    def save(self, dst):
        # Called by to_pdf_bytes on some paths. Dump buffer to destination.
        self._buf.seek(0)
        if hasattr(dst, 'write'):
            dst.write(self._buf.read())
        else:
            with open(dst, 'wb') as f:
                f.write(self._buf.read())
        self._buf.seek(0)


def analyze_and_file_single(file_bytes: bytes, filename: str,
                            project_name: str, user_name: str,
                            dest_folder: str = None,
                            archive_base: str = "") -> dict:
    """Run the Analyzer pipeline on ONE file, synchronously. Returns:

        {
          "status":       "filed" | "needs_review" | "error",
          "doc_type":     "receipt" | "invoice" | ... | None,
          "filed_path":   str | None,       # Dropbox path if auto-filed
          "confidence":   float,            # 0.0–1.0
          "new_filename": str | None,       # normalized name per naming convention
          "original_filename": str,
          "duplicate":    bool,             # true if Dropbox autorenamed due to collision
          "error":        str | None,
          "needs_review": bool,             # true iff status == 'needs_review'
        }

    On 'needs_review' status, no Dropbox write happens — FPBudget should
    stash the file bytes + OCR result locally so the user can finish
    filing via a review UI.

    dest_folder / archive_base (DOCUMENTS_HANDOFF Phase 2): a Payee-page
    upload has no project — the processed copy files into dest_folder
    (see auto_file_high_confidence) and the source archive under
    archive_base, both absolute Dropbox folders.
    """
    fs = _InMemoryFileStorage(file_bytes, filename)

    # Phase 1: stage to the project's source archive folder.
    batch_token, _total, errs = prepare_files([fs], project_name=project_name,
                                              archive_base=archive_base)
    if errs:
        return {
            "status":            "error",
            "doc_type":          None,
            "filed_path":        None,
            "confidence":        0.0,
            "new_filename":      None,
            "original_filename": filename,
            "duplicate":         False,
            "error":             errs[0].get("error") or "File preparation failed",
            "needs_review":      False,
        }

    # Phase 2: OCR + classify (synchronous — blocks ~2-5s per Veryfi call)
    items = run_analysis(batch_token)
    if not items:
        return {
            "status":            "error",
            "doc_type":          None,
            "filed_path":        None,
            "confidence":        0.0,
            "new_filename":      None,
            "original_filename": filename,
            "duplicate":         False,
            "error":             "No items after analysis",
            "needs_review":      False,
        }
    item = items[0]
    if item.get("error"):
        # Clean up temp files before returning
        try:
            remove_items_from_pending(batch_token, [item["id"]])
        except Exception:
            pass
        return {
            "status":            "error",
            "doc_type":          item.get("suggested_type"),
            "filed_path":        None,
            # The original bytes were already staged to _SOURCE_ARCHIVE before
            # the error — surface that path so the DocUpload row points at the
            # durable copy (was None, leaving the bytes unrecoverable and
            # invisible to every recovery tool). (Code review 2026-06-04.)
            "staged_path":       item.get("staged_path"),
            "confidence":        float(item.get("confidence") or 0.0),
            "new_filename":      None,
            "original_filename": filename,
            "duplicate":         False,
            "error":             item.get("error"),
            "needs_review":      False,
        }

    confidence = float(item.get("confidence") or 0.0)
    doc_type   = item.get("suggested_type")
    needs_rev  = bool(item.get("needs_review"))

    # Phase 3a: high-confidence → auto-file to the correct Dropbox folder.
    # auto_file_high_confidence handles the filing + duplicate-rename.
    if not needs_rev:
        try:
            auto_file_high_confidence(batch_token, project_name, user_name,
                                      dest_folder=dest_folder)
        except Exception as e:
            log.error(f"auto_file_high_confidence error: {e}", exc_info=True)
            # fall through to 'needs_review' return below

        autos = _auto_results.pop(batch_token, [])
        # Capture the source archive path AND the Veryfi response BEFORE
        # remove_items_from_pending mutates the item. Per user 2026-04-30:
        # we need vendor/amount/doc_date to flow back to the upload
        # handler so the doc-detail modal can show what Veryfi extracted
        # (previously they were getting dropped on high-confidence files).
        archive_path = item.get("staged_path")
        vr_for_caller = item.get("vr") or {}
        remove_items_from_pending(batch_token, [item["id"]])
        if autos:
            r = autos[0]
            return {
                "status":            "filed" if r.get("success") else "error",
                "doc_type":          doc_type,
                "filed_path":        r.get("dest_path"),
                "staged_path":       archive_path,  # permanent source archive
                "confidence":        confidence,
                "new_filename":      r.get("filename"),
                "original_filename": filename,
                "duplicate":         bool(r.get("duplicate")),
                "error":             r.get("error"),
                "needs_review":      False,
                "vr":                vr_for_caller,
            }

    # Phase 3b: low-confidence OR auto-file failed above → needs_review.
    # We leave the item in _pending (don't clean up temp files yet) so a
    # future review UI can finalize filing. Caller should stash what's
    # needed to drive a review later — e.g. the batch_token, item id, and
    # OCR result — in FPBudget's DocUpload row.
    return {
        "status":            "needs_review",
        "doc_type":          doc_type,
        "filed_path":        None,
        "staged_path":       item.get("staged_path"),  # _UPLOADS_PENDING/.../<id>.<ext>
        "confidence":        confidence,
        "new_filename":      build_name(item.get("vr") or {}, doc_type or "receipt", ext=_item_true_ext(item)) if doc_type else None,
        "original_filename": filename,
        "duplicate":         False,
        "error":             None,
        "needs_review":      True,
        "batch_token":       batch_token,   # for future review UI
        "item_id":           item["id"],
        "vr":                item.get("vr") or {},
    }


# ═══════════════════════════════════════════════════════════════════════════
# H7 (2026-07-20): batch durability. _raw_pending/_pending are per-process
# dicts; with 2 gunicorn workers + --max-requests recycling, a batch staged on
# one worker was invisible to the next request's worker and silently dropped.
# Fix: write-through every batch mutation to models.AnalyzerBatch and
# rehydrate on in-memory miss. Staged files are in Dropbox, so metadata is
# all that needs to survive. Fail-open: persistence errors log and never
# block the pipeline.
# ═══════════════════════════════════════════════════════════════════════════

def _hydrate_batch(batch_token):
    if not batch_token or batch_token in _raw_pending or batch_token in _pending:
        return
    try:
        from models import AnalyzerBatch
        import json as _j
        row = AnalyzerBatch.query.get(batch_token)
        if row is None:
            return
        if row.raw_json:
            _raw_pending[batch_token] = _j.loads(row.raw_json)
        if row.pending_json:
            _pending[batch_token] = _j.loads(row.pending_json)
        logging.info(f"[analyzer/H7] rehydrated batch {batch_token} from DB")
    except Exception as e:
        logging.warning(f"[analyzer/H7] hydrate failed for {batch_token}: {e}")


def _persist_batch(batch_token):
    if not batch_token:
        return
    try:
        from models import db, AnalyzerBatch
        from datetime import datetime as _dt, timedelta as _td
        import json as _j
        raw = _raw_pending.get(batch_token) or []
        pend = _pending.get(batch_token) or []
        row = AnalyzerBatch.query.get(batch_token)
        if not raw and not pend:
            if row is not None:
                db.session.delete(row)
                db.session.commit()
            return
        if row is None:
            row = AnalyzerBatch(batch_token=batch_token)
            db.session.add(row)
            # Opportunistic prune on batch creation only: stale batches older
            # than 7 days are abandoned uploads — the staged Dropbox files are
            # covered by the archive/trash sweeps.
            try:
                AnalyzerBatch.query.filter(
                    AnalyzerBatch.updated_at < _dt.utcnow() - _td(days=7)
                ).delete(synchronize_session=False)
            except Exception:
                pass
        row.raw_json = _j.dumps(raw)
        row.pending_json = _j.dumps(pend)
        row.updated_at = _dt.utcnow()
        db.session.commit()
    except Exception as e:
        logging.warning(f"[analyzer/H7] persist failed for {batch_token}: {e}")
        try:
            from models import db as _db
            _db.session.rollback()
        except Exception:
            pass


def _durable_batch(fn):
    """Hydrate-before / persist-after wrapper for batch_token-first functions."""
    import functools

    @functools.wraps(fn)
    def _wrapped(batch_token, *args, **kwargs):
        _hydrate_batch(batch_token)
        try:
            return fn(batch_token, *args, **kwargs)
        finally:
            _persist_batch(batch_token)
    return _wrapped


find_duplicate_groups     = _durable_batch(find_duplicate_groups)
remove_items_from_pending = _durable_batch(remove_items_from_pending)
run_analysis              = _durable_batch(run_analysis)
handle_duplicates_auto    = _durable_batch(handle_duplicates_auto)
mark_known_dupes          = _durable_batch(mark_known_dupes)
auto_file_high_confidence = _durable_batch(auto_file_high_confidence)
has_review_items          = _durable_batch(has_review_items)
flush_auto_results        = _durable_batch(flush_auto_results)
file_confirmed            = _durable_batch(file_confirmed)

# prepare_files generates the token internally, so it wraps by capturing the
# returned token instead of the decorator shape above.
_orig_prepare_files = prepare_files


def prepare_files(file_storages, batch_token=None, project_name="",
                  archive_base=""):
    if batch_token:
        _hydrate_batch(batch_token)
    res = _orig_prepare_files(file_storages, batch_token=batch_token,
                              project_name=project_name,
                              archive_base=archive_base)
    try:
        _persist_batch(res[0])
    except Exception:
        pass
    return res
