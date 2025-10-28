#!/usr/bin/env python3
# run_verify_smhista_en_v2.py
# Compare a synthesis JSON with PostgreSQL table public.recherche (SFD mapping EN-only)
# Default connection: localhost:5050 / smhistadb / admin@admin.com / admin

import json, os, subprocess, sys, re, unicodedata
from datetime import datetime

# ---- Hardcoded connection ----
PG_HOST = "localhost"
PG_PORT = 5050
PG_DB   = "smhistadb"
PG_USER = "admin@admin.com"
PG_PASSWORD = "admin"
PG_TABLE = "public.recherche"

# ---- Mapping (EN-only) ----
# ("column", "json.path(s)", "transform")
# Transforms: NONE | INT | SMALLINT | YYMM_FROM_YYYY_MM | BOOL_FROM_PINBLOCKFORMAT | CONST:<value> | SKIP | FIRST_NON_EMPTY
MAPPING = [
    ("local_date_time",          "transactionIdentification.localDateTime",                      "NONE"),
    ("trx_correlation_id",       "originalTransactionData.technicalInfoTransactionUuid",        "NONE"),
    ("pan_entry_mode_id",        "", "SKIP"),   # RV1
    ("protocol_id",              "", "SKIP"),   # Null
    ("trx_nature_id",            "", "SKIP"),   # RV2
    ("trx_type_id",              "", "SKIP"),   # RV3
    ("used_route_id",            "", "SKIP"),   # Null

    # IMPORTANT: first non-empty between acquirer.institutionId and initial_acquirer.institutionId
    ("acquirer_institution_id",  "acquirer.institutionId|initial_acquirer.institutionId",       "FIRST_NON_EMPTY"),

    ("amount",                   "transactionDetails.totalAmount.amount",                       "INT"),
    ("currency",                 "transactionDetails.totalAmount.currency",                     "SMALLINT"),
    ("author_code",              "response.authorisationCode",                                  "NONE"),
    ("response_code_passerelle", "initial_Response.responseCode",                               "NONE"),
    ("response_code_tpe",        "response.responseCode",                                       "NONE"),
    ("card_expiry_date",         "card.expiryDate",                                             "YYMM_FROM_YYYY_MM"),
    ("company_registration_number","merchantAgreement.companyRegistrationNumber",               "NONE"),
    ("merchant_id",              "executionContract.executionContractId",                       "NONE"),
    ("pan_id",                   "token.tokenPrimaryAccountNumber",                             "NONE"),
    ("ert",                      "initial_TransactionContext.regulatoryAndTechnicalEnvironment","NONE"),
    ("pin_online_presence",      "security.pinBlockFormat",                                     "BOOL_FROM_PINBLOCKFORMAT"),
    ("intern_reversal",          "",                                                            "CONST:null"),
    ("trx_reference",            "transactionIdentification.transactionReference",              "NONE"),
]

# ---- helpers ----
def _norm_key(k: str) -> str:
    nk = unicodedata.normalize('NFKD', k).encode('ascii','ignore').decode('ascii')
    return re.sub(r'__+', '_', nk.replace(" ", "_").lower())

def _extract(obj, path: str):
    cur = obj
    for part in path.split("."):
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]; continue
        if isinstance(cur, dict):
            np = _norm_key(part)
            for k,v in cur.items():
                if _norm_key(k) == np:
                    cur = v; break
            else:
                return None
            continue
        return None
    return cur

def _first_non_empty(obj, path_union: str):
    for p in path_union.split("|"):
        v = _extract(obj, p)
        if v not in (None, "", []):
            return v
    return None

def _to_int(v):
    if v is None: return None
    s = re.sub(r"[^0-9-]", "", str(v))
    return int(s) if s else None

def _to_smallint(v):
    x = _to_int(v)
    return max(-32768, min(32767, x)) if x is not None else None

def _yymm_from_yyyy_mm(s):
    if not s: return None
    s = str(s).strip()
    if len(s) >= 7 and s[4] == "-":
        return s[2:4] + s[5:7]         # 2029-12 -> 2912
    m = re.search(r"(\d{2})(\d{2})$", s)
    return "".join(m.groups()) if m else None

def _bool_from_pinblock(fmt):
    if fmt is None: return None
    return str(fmt).upper() != "NPIN"

def _normalize_for_db(col, exp_str):
    if col == "local_date_time" and exp_str:
        s = str(exp_str).replace("T", " ").replace("Z", "")
        if "." in s: s = s.split(".", 1)[0]
        return s
    return exp_str

def _compute_expected(data):
    out = {}
    for col, path, tf in MAPPING:
        if tf == "SKIP":
            out[col] = None; continue
        if tf.startswith("CONST:"):
            raw = tf.split("CONST:",1)[1].lower()
            if raw == "true":  out[col] = True
            elif raw == "false":out[col] = False
            elif raw == "null": out[col] = None
            else: out[col] = raw
            continue
        if tf == "FIRST_NON_EMPTY" or "|" in path:
            val = _first_non_empty(data, path)
        else:
            val = _extract(data, path)

        if tf == "INT": val = _to_int(val)
        elif tf == "SMALLINT": val = _to_smallint(val)
        elif tf == "YYMM_FROM_YYYY_MM": val = _yymm_from_yyyy_mm(val)
        elif tf == "BOOL_FROM_PINBLOCKFORMAT": val = _bool_from_pinblock(val)
        out[col] = val
    return out

def _psql_select(cols, where):
    env = os.environ.copy()
    env["PGPASSWORD"] = PG_PASSWORD
    cmd = [
        "psql","-h",PG_HOST,"-p",str(PG_PORT),"-U",PG_USER,"-d",PG_DB,
        "-A","-t","-F","|","-c",f"SELECT {', '.join(cols)} FROM {PG_TABLE} WHERE {where} LIMIT 1;"
    ]
    out = subprocess.check_output(cmd, env=env, stderr=subprocess.STDOUT, text=True)
    lines = [ln.strip() for ln in out.splitlines() if ln.strip()]
    return lines[0].split("|") if lines else None

def _guess_where(data):
    for col, path in [
        ("trx_reference",      "transactionIdentification.transactionReference"),
        ("author_code",        "response.authorisationCode"),
        ("trx_correlation_id", "originalTransactionData.technicalInfoTransactionUuid"),
    ]:
        v = _extract(data, path)
        if v:
            return f\"{col}='{str(v).replace(\"'\",\"''\")}'\"
    return None

def main():
    if len(sys.argv) < 2:
        print("Usage: python run_verify_smhista_en_v2.py <file.json>")
        sys.exit(1)
    json_path = sys.argv[1]
    with open(json_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    expected = _compute_expected(data)
    cols = [c for c,_,_ in MAPPING]
    where = _guess_where(data)
    if not where:
        print("❌ No WHERE deduced (trx_reference / author_code / trx_correlation_id)")
        sys.exit(2)

    db_vals = _psql_select(cols, where)
    if not db_vals:
        print("❌ No row found for", where); sys.exit(4)

    print(f"Table: {PG_TABLE} | WHERE: {where}\\n")
    ok_all = True
    for (col,_,_), dbv in zip(MAPPING, db_vals):
        exp = expected[col]
        exp_str = "" if exp is None else str(exp)
        db_str  = "" if dbv is None else str(dbv)
        exp_str = _normalize_for_db(col, exp_str)
        ok = (exp_str == db_str)
        ok_all &= ok
        print(("✅" if ok else "❌"), f"{col:30s} JSON={exp_str} | DB={db_str}")

    if ok_all:
        print("\\n✅ All fields match.")
    else:
        print("\\n⚠️ Differences detected.")

if __name__ == "__main__":
    main()
