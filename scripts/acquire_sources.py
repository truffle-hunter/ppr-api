#!/usr/bin/env python3
"""
Capture raw source material, unaltered, for the PPR pipeline.

Runs on a GitHub Actions runner (open internet). Writes everything under OUT_DIR
with a sources.json index (url, fetched_at, http status, headers, sha256, bytes).

Groups (select with --groups):
  ppr      PPR-ALL.zip exactly as published, plus TLS chain diagnostics
  site     the register's own pages (rules, FAQ, downloads) and every per-county/year
           download it links to
  cso      CSO PxStat housing tables (JSON-stat 2.0), discovered from the catalogue
  wayback  every distinct archived copy of PPR-ALL.zip on web.archive.org
  law      the statute that creates the register

TLS: the register's server has historically sent an incomplete certificate chain.
We never disable verification. If verification fails we follow the leaf
certificate's AIA "CA Issuers" pointer to fetch the missing intermediate, then
verify again against the system/certifi roots plus that intermediate.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import html.parser
import json
import os
import re
import socket
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

UA = "ppr-api-source-archiver/2.0 (+https://github.com/truffle-hunter/ppr-api)"
PPR_HOST = "www.propertypriceregister.ie"
PPR_ALL_URL = ("https://www.propertypriceregister.ie/website/npsra/ppr/npsra-ppr.nsf/"
               "Downloads/PPR-ALL.zip/$FILE/PPR-ALL.zip")

INDEX: list[dict] = []


def now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def log(*a):
    print(*a, file=sys.stderr, flush=True)


# ---------------------------------------------------------------- TLS ------
_EXTRA_PEM: list[str] = []


def _ctx() -> ssl.SSLContext:
    ctx = ssl.create_default_context()
    try:
        import certifi  # type: ignore
        ctx.load_verify_locations(certifi.where())
    except Exception:
        pass
    for pem in _EXTRA_PEM:
        ctx.load_verify_locations(cadata=pem)
    return ctx


def repair_chain(host: str, out: Path) -> dict:
    """Fetch the missing intermediate via AIA; return diagnostics."""
    diag: dict = {"host": host, "at": now()}
    raw = ssl.create_default_context()
    raw.check_hostname = False
    raw.verify_mode = ssl.CERT_NONE  # diagnostics only: we read the leaf, send no data
    with socket.create_connection((host, 443), timeout=30) as s:
        with raw.wrap_socket(s, server_hostname=host) as t:
            leaf_der = t.getpeercert(binary_form=True)
    from cryptography import x509  # type: ignore
    from cryptography.hazmat.primitives import serialization  # type: ignore
    from cryptography.x509.oid import AuthorityInformationAccessOID, ExtensionOID  # type: ignore
    leaf = x509.load_der_x509_certificate(leaf_der)
    diag["leaf_subject"] = leaf.subject.rfc4514_string()
    diag["leaf_issuer"] = leaf.issuer.rfc4514_string()
    diag["leaf_not_after"] = leaf.not_valid_after_utc.isoformat()
    diag["leaf_sha256"] = hashlib.sha256(leaf_der).hexdigest()
    aia = leaf.extensions.get_extension_for_oid(ExtensionOID.AUTHORITY_INFORMATION_ACCESS).value
    urls = [d.access_location.value for d in aia if d.access_method == AuthorityInformationAccessOID.CA_ISSUERS]
    diag["aia_ca_issuers"] = urls
    for u in urls:
        with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": UA}), timeout=30) as r:
            data = r.read()
        try:
            inter = x509.load_der_x509_certificate(data)
        except Exception:
            inter = x509.load_pem_x509_certificate(data)
        pem = inter.public_bytes(serialization.Encoding.PEM).decode()
        _EXTRA_PEM.append(pem)
        (out / "intermediate.pem").write_text(pem)
        diag["intermediate_subject"] = inter.subject.rfc4514_string()
        diag["intermediate_sha256"] = hashlib.sha256(inter.public_bytes(serialization.Encoding.DER)).hexdigest()
        diag["intermediate_not_after"] = inter.not_valid_after_utc.isoformat()
    return diag


def fetch(url: str, dest: Path | None, *, group: str, timeout: int = 120, retries: int = 3,
          verify_note: str = "verified") -> bytes | None:
    last = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Encoding": "identity"})
            with urllib.request.urlopen(req, timeout=timeout, context=_ctx()) as r:
                data = r.read()
                status, headers = r.status, dict(r.headers.items())
            entry = {"group": group, "url": url, "fetched_at": now(), "status": status,
                     "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest(),
                     "md5": hashlib.md5(data).hexdigest(), "headers": headers, "tls": verify_note}
            if dest is not None:
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(data)
                entry["path"] = str(dest)
            INDEX.append(entry)
            return data
        except urllib.error.HTTPError as e:
            INDEX.append({"group": group, "url": url, "fetched_at": now(), "status": e.code, "error": str(e)})
            return None
        except Exception as e:  # network / TLS
            last = e
            time.sleep(2 * (attempt + 1))
    INDEX.append({"group": group, "url": url, "fetched_at": now(), "error": repr(last)})
    log("FAILED", url, repr(last))
    return None


def ensure_tls(out: Path) -> dict:
    try:
        with socket.create_connection((PPR_HOST, 443), timeout=30) as s:
            with _ctx().wrap_socket(s, server_hostname=PPR_HOST):
                return {"verified_without_repair": True}
    except ssl.SSLError as e:
        log("TLS verification failed, repairing chain via AIA:", e)
        d = repair_chain(PPR_HOST, out)
        d["verified_without_repair"] = False
        d["original_error"] = str(e)
        with socket.create_connection((PPR_HOST, 443), timeout=30) as s:
            with _ctx().wrap_socket(s, server_hostname=PPR_HOST):
                d["verified_after_repair"] = True
        return d


# ------------------------------------------------------------- groups -----
class Links(html.parser.HTMLParser):
    def __init__(self):
        super().__init__()
        self.links: list[str] = []

    def handle_starttag(self, tag, attrs):
        for k, v in attrs:
            if k in ("href", "src", "action") and v:
                self.links.append(v)


def g_ppr(out: Path):
    d = out / "ppr"
    d.mkdir(parents=True, exist_ok=True)
    tls = ensure_tls(d)
    (d / "tls.json").write_text(json.dumps(tls, indent=2))
    data = fetch(PPR_ALL_URL, d / "PPR-ALL.zip", group="ppr", timeout=300)
    if not data:
        raise SystemExit("could not fetch PPR-ALL.zip")


def g_site(out: Path, max_pages: int = 120):
    d = out / "site"
    ensure_tls(d.parent / "ppr") if not _EXTRA_PEM else None
    seeds = [
        "https://www.propertypriceregister.ie/",
        "https://www.propertypriceregister.ie/website/npsra/pprweb.nsf/page/ppr-home-en",
        "https://www.propertypriceregister.ie/website/npsra/ppr/npsra-ppr.nsf/Downloads?OpenForm",
    ]
    seen, queue, downloads = set(), list(seeds), set()
    while queue and len(seen) < max_pages:
        u = queue.pop(0)
        if u in seen:
            continue
        seen.add(u)
        name = re.sub(r"[^A-Za-z0-9._-]+", "_", u.split("://", 1)[1])[:180] + ".html"
        data = fetch(u, d / "pages" / name, group="site", timeout=60)
        time.sleep(0.5)
        if not data:
            continue
        p = Links()
        try:
            p.feed(data.decode("utf-8", "replace"))
        except Exception:
            continue
        for l in p.links:
            a = urllib.parse.urljoin(u, l).split("#", 1)[0]
            pu = urllib.parse.urlparse(a)
            if pu.netloc.lower() not in (PPR_HOST, "propertypriceregister.ie"):
                continue
            low = a.lower()
            if re.search(r"\.(csv|zip)(/|$|\?)", low) or "$file" in low:
                downloads.add(a)
            elif re.search(r"\.(css|js|png|jpe?g|gif|ico|svg|woff2?|pdf)(\?|$)", low):
                continue
            elif "pprweb.nsf/ppr-by-date" in low or "searchview" in low:
                continue  # search results: sampled separately
            else:
                queue.append(a)
    (d / "downloads.json").write_text(json.dumps(sorted(downloads), indent=1))
    for a in sorted(downloads):
        if "PPR-ALL" in a:
            continue  # captured by the ppr group
        fn = urllib.parse.unquote(a.rstrip("/").split("/")[-1])
        fetch(a, d / "downloads" / fn, group="site-download", timeout=120)
        time.sleep(0.4)


def g_cso(out: Path):
    d = out / "cso"
    base = "https://ws.cso.ie/public/api.restful/PxStat.Data.Cube_API"
    cat = fetch(f"{base}.ReadCollection", d / "collection.json", group="cso", timeout=300)
    codes: dict[str, str] = {}
    if cat:
        try:
            j = json.loads(cat)
            items = j.get("link", {}).get("item", []) if isinstance(j, dict) else []
            for it in items:
                code = (it.get("extension") or {}).get("matrix") or it.get("label", "")
                title = it.get("label", "")
                if re.match(r"^HP[A-Z]\d+", str(code)) or re.search(
                        r"residential property|dwelling|property price|housing", title, re.I):
                    codes[str(code)] = title
        except Exception as e:
            log("catalogue parse failed", e)
    for c in ["HPM09", "HPM04", "HPM05", "HPM06", "HPM07", "HPM08", "HPM02", "HPM03",
              "HPA02", "HPA06", "HPA09", "HPA10", "HPA11", "HPA12", "HPA13"]:
        codes.setdefault(c, "")
    (d / "codes.json").write_text(json.dumps(codes, indent=1, ensure_ascii=False))
    for c in sorted(codes):
        if not re.match(r"^[A-Z]{2,4}\d{2,3}[A-Z]?$", c):
            continue
        fetch(f"{base}.ReadDataset/{c}/JSON-stat/2.0/en", d / f"{c}.json", group="cso", timeout=180)
        time.sleep(0.3)


def g_wayback(out: Path):
    d = out / "wayback"
    q = "https://web.archive.org/cdx/search/cdx?" + urllib.parse.urlencode({
        "url": "propertypriceregister.ie", "matchType": "domain", "output": "json",
        "fl": "timestamp,original,statuscode,mimetype,digest,length",
        "filter": "original:.*[Pp][Pp][Rr]-.*", "limit": "100000"})
    raw = fetch(q, d / "cdx_all.json", group="wayback", timeout=300)
    rows = json.loads(raw)[1:] if raw else []
    wanted, seen = [], set()
    for ts, orig, st, mt, dg, ln in rows:
        if st != "200" or not re.search(r"ppr-all\.zip", orig, re.I):
            continue
        if dg in seen:
            continue
        seen.add(dg)
        wanted.append((ts, orig, dg))
    log(f"wayback: {len(wanted)} distinct PPR-ALL.zip captures")
    for ts, orig, dg in wanted:
        fetch(f"https://web.archive.org/web/{ts}id_/{orig}", d / "zips" / f"PPR-ALL_{ts}.zip",
              group="wayback", timeout=600, retries=4)
        time.sleep(2)


def g_law(out: Path):
    d = out / "law"
    for u in ["https://www.irishstatutebook.ie/eli/2011/act/40/section/86/enacted/en/html",
              "https://www.irishstatutebook.ie/eli/2011/act/40/section/87/enacted/en/html",
              "https://www.irishstatutebook.ie/eli/2011/act/40/enacted/en/html"]:
        fetch(u, d / (re.sub(r"[^A-Za-z0-9]+", "_", u.split("eli/")[1]) + ".html"), group="law")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="out")
    ap.add_argument("--groups", default="ppr,site,cso,wayback,law")
    a = ap.parse_args()
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    fns = {"ppr": g_ppr, "site": g_site, "cso": g_cso, "wayback": g_wayback, "law": g_law}
    errors = {}
    for g in a.groups.split(","):
        log("== group", g)
        try:
            fns[g](out)
        except SystemExit:
            raise
        except Exception as e:
            errors[g] = repr(e)
            log("group failed", g, repr(e))
        (out / "sources.json").write_text(json.dumps({"captured_at": now(), "errors": errors,
                                                      "items": INDEX}, indent=1, ensure_ascii=False))
    log("done", json.dumps(errors))


if __name__ == "__main__":
    main()
