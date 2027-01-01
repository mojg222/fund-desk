#!/usr/bin/env python3
"""운용데스크 데이터 갱신 스크립트

종가 기준으로 두 파일을 만듭니다.
  data/market.csv  종목별 일별 종가·거래량·외국인/기관 순매수 (KRX, pykrx 사용)
  data/macro.json  금리·환율·물가 시계열 (한국은행 ECOS, 미국 FRED)

사용:  python pipeline/update_data.py --out data
환경변수:
  ECOS_KEY  한국은행 ECOS 인증키 (https://ecos.bok.or.kr, 무료). 없으면 한국 금리·물가는 건너뜁니다.
  KRX_ID / KRX_PW  KRX 로그인이 필요한 pykrx 버전에서만 사용합니다.

주의: 실제 KRX/ECOS/FRED 서버에 대한 호출은 이 스크립트를 만든 환경에서 실행해 보지 못했습니다.
(가짜 데이터 소스로 CSV/JSON 형식과 앱 호환성만 검증했습니다.) 처음 실행할 때 로그를 확인하세요.
"""
import argparse
import csv
import datetime as dt
import json
import os
import sys
import time
import urllib.request

KST = dt.timezone(dt.timedelta(hours=9))


def log(*a):
    print(*a, file=sys.stderr, flush=True)


def http_bytes(url):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (fund-desk)"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return r.read()


def http_get(url, headers=None):
    h = {"User-Agent": "Mozilla/5.0 (fund-desk)"}
    h.update(headers or {})
    req = urllib.request.Request(url, headers=h)
    with urllib.request.urlopen(req, timeout=40) as r:
        return r.read().decode("utf-8", "replace")


def retry(fn, tries=3, wait=1.5, what=""):
    for i in range(tries):
        try:
            return fn()
        except Exception as e:  # noqa: BLE001
            if i == tries - 1:
                log(f"  실패({what}): {e}")
                return None
            time.sleep(wait * (i + 1))


# ----------------------------------------------------------------------------
# 1) 시장 데이터 (KRX)
# ----------------------------------------------------------------------------
def fetch_market(out_path, days=250, top_kospi=250, top_kosdaq=350, pause=0.35, stock=None):
    if stock is None:
        from pykrx import stock  # noqa: PLC0415  (필요할 때만 불러옴)
    today = dt.datetime.now(KST).date()
    start = (today - dt.timedelta(days=int(days * 1.7) + 10)).strftime("%Y%m%d")
    end = today.strftime("%Y%m%d")

    ref = retry(lambda: stock.get_market_ohlcv_by_date(start, end, "005930"), what="거래일 조회")
    if ref is None or len(ref) == 0:
        raise RuntimeError("거래일 목록을 가져오지 못했습니다 (005930 일별 시세 조회 실패).")
    tdays = [d.strftime("%Y%m%d") for d in ref.index][-days:]
    latest = tdays[-1]
    log(f"거래일 {len(tdays)}일 ({tdays[0]} ~ {latest})")

    # 종목 풀: 최근일 거래대금 상위 N개 (시장별)
    universe = {}
    for mk, topn in (("KOSPI", top_kospi), ("KOSDAQ", top_kosdaq)):
        o = retry(lambda mk=mk: stock.get_market_ohlcv(latest, market=mk), what=f"{mk} 최근일 시세")
        if o is None or len(o) == 0:
            raise RuntimeError(f"{mk} 최근일 시세를 가져오지 못했습니다.")
        o = o[o["거래대금"] > 0].sort_values("거래대금", ascending=False).head(topn)
        for t in o.index:
            universe[str(t)] = mk
        log(f"{mk} 종목 풀 {len(o)}개")

    sector = {}
    for mk in ("KOSPI", "KOSDAQ"):
        try:
            sc = stock.get_market_sector_classifications(latest, mk)
            for t, row in sc.iterrows():
                sector[str(t)] = str(row.get("업종명", "-"))
        except Exception as e:  # noqa: BLE001
            log(f"  업종 분류 생략({mk}): {e}")

    # 증분 갱신: 이미 받은 거래일(수급 포함)은 그대로 쓰고, 빠진 날짜만 새로 받습니다. 호출 수가 줄어 KRX 차단·세션 만료를 피하고,
    # 실패한 날은 다음 실행 때 자동으로 다시 시도됩니다.
    names, rows, failed, have = {}, [], 0, set()
    try:
        if os.path.exists(out_path):
            with open(out_path, encoding="utf-8", newline="") as f:
                rd = csv.reader(f)
                head = next(rd, [])
                if len(head) >= 9 and head[7] == "외국인순매수":
                    keep = set(tdays)
                    for x in rd:
                        if len(x) >= 9 and x[0] in keep and x[3] != "ETF":  # ETF는 매 실행마다 새로 받아 붙입니다
                            rows.append((x[0], x[1], x[2], x[3], x[4], int(float(x[5])), int(float(x[6])), int(float(x[7] or 0)), int(float(x[8] or 0))))
                            have.add(x[0])
                            names.setdefault(x[1], x[2])
    except Exception as e:  # noqa: BLE001
        log(f"  기존 파일 읽기 실패, 전체를 새로 받습니다: {e}")
        names, rows, have = {}, [], set()
    need = [d for d in tdays if d not in have]
    log(f"기존 {len(have)}일 재사용, 새로 받을 거래일 {len(need)}일")
    skipped, streak = [], 0
    for di, d in enumerate(reversed(need)):  # 최신 날짜부터(가장 중요한 날을 먼저 확보)
        day_rows = []
        ok = True
        for mk in ("KOSPI", "KOSDAQ"):
            oh = retry(lambda mk=mk, d=d: stock.get_market_ohlcv(d, market=mk), what=f"{d} {mk} 시세")
            fr = retry(lambda mk=mk, d=d: stock.get_market_net_purchases_of_equities(d, d, mk, "외국인"), what=f"{d} {mk} 외국인")
            ins = retry(lambda mk=mk, d=d: stock.get_market_net_purchases_of_equities(d, d, mk, "기관합계"), what=f"{d} {mk} 기관")
            if oh is None or fr is None or ins is None:
                ok = False
                break
            for t in oh.index:
                t = str(t)
                if universe.get(t) != mk:
                    continue
                close, vol = float(oh.at[t, "종가"]), float(oh.at[t, "거래량"])
                if close <= 0:
                    continue  # 거래정지 등
                f = float(fr.at[t, "순매수거래대금"]) if t in fr.index else 0.0
                i = float(ins.at[t, "순매수거래대금"]) if t in ins.index else 0.0
                if t not in names:
                    nm = fr.at[t, "종목명"] if (t in fr.index and "종목명" in fr.columns) else None
                    names[t] = nm if nm else (retry(lambda t=t: stock.get_market_ticker_name(t), what="종목명") or t)
                day_rows.append((d, t, names[t], mk, sector.get(t, "-"), int(close), int(vol), int(f), int(i)))
        if ok:
            rows.extend(day_rows)
            streak = 0
        else:
            failed += 1
            streak += 1
            skipped.append(d)
            log(f"  {d} 건너뜀")
            if streak >= 5:
                log("  연속 5일 실패: KRX 접속이 막힌 것으로 보고 중단합니다. 받은 날짜까지만 저장하고 나머지는 다음 실행에서 이어 받습니다.")
                break
        if (di + 1) % 20 == 0:
            log(f"  진행 {di + 1}/{len(need)}")
        time.sleep(pause)
    if need and len(skipped) == len(need) or (not rows):
        raise RuntimeError(f"새로 받은 거래일이 없습니다({len(skipped)}/{len(need)}일 실패). 기존 파일을 유지합니다.")
    if skipped:
        log(f"  ※ 못 받은 날짜 {len(skipped)}일 ({min(skipped)} ~ {max(skipped)}) — 다음 실행에서 다시 시도합니다.")
    got = sorted({r[0] for r in rows})
    if got and got[-1] < latest:
        log(f"  ※ 최신 거래일({latest})이 아직 없습니다. 현재 파일의 마지막 날짜는 {got[-1]}입니다.")
    rows.sort(key=lambda r: (r[0], r[1]))

    os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
    tmp = out_path + ".tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["일자", "종목코드", "종목명", "시장", "업종", "종가", "거래량", "외국인순매수", "기관순매수"])
        w.writerows(rows)
    os.replace(tmp, out_path)
    log(f"market.csv 저장: {len(rows)}행, 종목 {len(names)}개, 순매수 단위는 원")


def append_etf(out_path, days=100, top_etf=300, pause=0.1, fdr=None, keep_codes=(), workers=6):
    """KRX(pykrx) 경로는 주식만 받으므로, ETF 가격(수급 없음)은 FinanceDataReader로 받아 같은 market.csv 끝에 붙입니다.
    기존 파일의 ETF 행은 지우고 새로 받은 행으로 교체합니다. 보유·관심 종목(keep_codes)은 거래대금이 작아도 포함합니다."""
    if fdr is None:
        import FinanceDataReader as fdr  # noqa: PLC0415
    today = dt.datetime.now(KST).date()
    start = (today - dt.timedelta(days=int(days * 1.7) + 10)).strftime("%Y-%m-%d")
    lst = retry(lambda: fdr.StockListing("ETF/KR"), what="ETF 목록")
    if lst is None or len(lst) == 0:
        raise RuntimeError("ETF 목록을 가져오지 못했습니다.")
    key = "Amount" if "Amount" in lst.columns else ("Marcap" if "Marcap" in lst.columns else None)
    if key:
        lst = lst.sort_values(key, ascending=False)
    code_col = "Code" if "Code" in lst.columns else "Symbol"
    lst = lst.copy()
    lst["_c"] = lst[code_col].astype(str).str.zfill(6)
    want = set(keep_codes)
    lst = lst[(lst["_c"].isin(want)) | (lst.index.isin(lst.head(top_etf).index))]
    from concurrent.futures import ThreadPoolExecutor
    items = [(r["_c"], str(r.get("Name", r["_c"]))) for _, r in lst.iterrows()]

    def one(it):
        code, nm = it
        df = retry(lambda: fdr.DataReader(code, start), tries=2, what=code)
        time.sleep(pause)
        return code, nm, df

    rows, n = [], 0
    with ThreadPoolExecutor(max_workers=workers) as ex:  # ETF마다 한 번씩 받으므로 동시에 여러 개를 요청
        for code, nm, df in ex.map(one, items):
            if df is None or len(df) < 71:
                log(f"[ETF 제외] {code} {nm}: 가격 이력 {0 if df is None else len(df)}일 (71일 미만)")
                continue
            for idx, x in df.tail(days).iterrows():
                if float(x["Close"]) <= 0:
                    continue
                rows.append((idx.strftime("%Y%m%d"), code, nm, "ETF", "ETF", int(x["Close"]), int(x["Volume"]), 0, 0))
            n += 1
    if n < 20:
        raise RuntimeError(f"받은 ETF가 너무 적습니다({n}개). ETF는 건너뜁니다.")
    with open(out_path, encoding="utf-8", newline="") as f:
        rd = csv.reader(f)
        head = next(rd)
        base = [x for x in rd if len(x) >= 9 and x[3] != "ETF"]
    tmp = out_path + ".tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(head)
        w.writerows(base)
        w.writerows(rows)
    os.replace(tmp, out_path)
    log(f"ETF {n}개 추가 (가격만, 수급 없음): {len(rows)}행")


def slim_market(out_path, min_tv_eok=1.0, keep_codes=()):
    """최근 20거래일 평균 거래대금이 min_tv_eok(억원) 미만인 주식(ETF 제외)을 market.csv에서 뺍니다.
    거의 거래되지 않는 종목은 순위·후보에서도 걸러지는데 파일 크기와 앱 로딩 시간만 키우기 때문입니다.
    keep_codes(관심종목)는 거래대금과 상관없이 남깁니다."""
    if not min_tv_eok or min_tv_eok <= 0:
        return 0
    with open(out_path, encoding="utf-8", newline="") as f:
        rd = csv.reader(f)
        head = next(rd)
        rows = [x for x in rd if len(x) >= 9]
    dates = sorted({x[0] for x in rows})
    last20 = set(dates[-20:])
    tv = {}
    for x in rows:
        if x[0] in last20 and x[3] != "ETF":
            try:
                tv[x[1]] = tv.get(x[1], 0) + int(float(x[5])) * int(float(x[6]))
            except ValueError:
                pass
    n20 = max(1, len(last20))
    keep = set(keep_codes)
    drop = {x[1] for x in rows if x[3] != "ETF" and x[1] not in keep and tv.get(x[1], 0) / n20 < min_tv_eok * 1e8}
    if not drop:
        return 0
    kept = [x for x in rows if x[1] not in drop]
    tmp = out_path + ".tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(head)
        w.writerows(kept)
    os.replace(tmp, out_path)
    log(f"거래대금 {min_tv_eok:g}억원 미만 주식 {len(drop)}개 제외: {len(rows)}행 → {len(kept)}행")
    return len(drop)


def fetch_market_fdr(out_path, days=250, top_kospi=1000, top_kosdaq=2000, pause=0.15, fdr=None, top_etf=5000, etf_days=130):
    """대체 경로: FinanceDataReader (KRX 로그인 불필요). 수급(외국인/기관) 열은 비워 둡니다.
    앱은 수급 열이 없으면 수급 항목을 제외하고 나머지 4개 항목으로 점수를 계산합니다."""
    if fdr is None:
        import FinanceDataReader as fdr  # noqa: PLC0415
    today = dt.datetime.now(KST).date()
    start = (today - dt.timedelta(days=int(days * 1.7) + 10)).strftime("%Y-%m-%d")
    rows, names, seen = [], 0, set()
    plan = [("KOSPI", top_kospi, "KOSPI"), ("KOSDAQ", top_kosdaq, "KOSDAQ")]
    if top_etf > 0:
        plan.append(("ETF", top_etf, "ETF/KR"))
    for mk, topn, listing in plan:
        lst = retry(lambda listing=listing: fdr.StockListing(listing), what=f"{mk} 종목 목록")
        if lst is None or len(lst) == 0:
            raise RuntimeError(f"{mk} 종목 목록을 가져오지 못했습니다.")
        key = "Amount" if "Amount" in lst.columns else ("Marcap" if "Marcap" in lst.columns else None)
        if key:
            lst = lst.sort_values(key, ascending=False)
        lst = lst.head(topn)
        sec_col = "Sector" if "Sector" in lst.columns else None
        code_col = "Code" if "Code" in lst.columns else "Symbol"
        for _, r in lst.iterrows():
            code = str(r[code_col]).zfill(6)
            if code in seen:
                continue
            seen.add(code)
            df = retry(lambda code=code: fdr.DataReader(code, start), tries=2, what=code)
            if df is None or len(df) < 71:
                if mk == "ETF":
                    log(f"[ETF 제외] {code} {r.get('Name', '')}: 가격 이력 {0 if df is None else len(df)}일 (71일 미만)")
                continue
            df = df.tail(min(days, etf_days) if mk == "ETF" else days)
            nm = str(r.get("Name", code))
            sec = str(r[sec_col]) if sec_col and r[sec_col] == r[sec_col] else ("ETF" if mk == "ETF" else "-")
            for idx, x in df.iterrows():
                if float(x["Close"]) <= 0:
                    continue
                rows.append((idx.strftime("%Y%m%d"), code, nm, mk, sec, int(x["Close"]), int(x["Volume"])))
            names += 1
            time.sleep(pause)
        log(f"{mk} 완료 (누적 종목 {names}개)")
    if names < 50:
        raise RuntimeError(f"받은 종목이 너무 적습니다({names}개). 기존 파일을 유지합니다.")
    os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
    tmp = out_path + ".tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["일자", "종목코드", "종목명", "시장", "업종", "종가", "거래량"])
        w.writerows(rows)
    os.replace(tmp, out_path)
    log(f"market.csv 저장(수급 없음): {len(rows)}행, 종목 {names}개")


# ----------------------------------------------------------------------------
# 2) 매크로 (ECOS / FRED)
# ----------------------------------------------------------------------------
def fred_series(sid, start):
    txt = http_get(f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={sid}&cosd={start}")
    out = []
    for i, line in enumerate(txt.strip().splitlines()):
        if i == 0:
            continue
        p = line.split(",")
        if len(p) < 2 or p[1] in (".", ""):
            continue
        try:
            out.append((p[0][:10], float(p[1])))
        except ValueError:
            pass
    return out


def ecos_series(key, stat, cycle, start, end, item):
    url = f"https://ecos.bok.or.kr/api/StatisticSearch/{key}/json/kr/1/10000/{stat}/{cycle}/{start}/{end}/{item}"
    data = json.loads(http_get(url))
    rows = data.get("StatisticSearch", {}).get("row", [])
    out = []
    for r in rows:
        t, v = r["TIME"], r.get("DATA_VALUE")
        if v in (None, ""):
            continue
        d = f"{t[:4]}-{t[4:6]}-{t[6:8]}" if len(t) == 8 else f"{t[:4]}-{t[4:6]}-01"
        out.append((d, float(v)))
    return sorted(out)


def to_yoy(pts):
    """월간 지수 -> 전년 동월 대비 상승률(%)"""
    m = {d[:7]: v for d, v in pts}
    out = []
    for d, v in pts:
        y, mo = int(d[:4]), d[5:7]
        prev = m.get(f"{y - 1}-{mo}")
        if prev:
            out.append((d, round((v / prev - 1) * 100, 2)))
    return out


def fetch_macro(out_path, ecos_key=None):
    today = dt.datetime.now(KST).date()
    s_d = (today - dt.timedelta(days=430)).strftime("%Y-%m-%d")
    s_m = (today - dt.timedelta(days=1200)).strftime("%Y-%m-%d")
    e_d, e_m = today.strftime("%Y%m%d"), today.strftime("%Y%m")
    sd, sm = s_d.replace("-", ""), s_m[:7].replace("-", "")
    series = {}

    def put(sid, name, unit, freq, pts, keep):
        if pts:
            series[sid] = {"name": name, "unit": unit, "freq": freq, "pts": [[d, round(v, 4)] for d, v in pts[-keep:]]}
            log(f"  {sid}: {len(pts)}개, 최근 {pts[-1][0]} = {pts[-1][1]}")

    def tryit(label, fn):
        try:
            return fn()
        except Exception as e:  # noqa: BLE001
            log(f"  {label} 실패: {e}")
            return None

    put("us10y", "미국 국채 10년", "%", "D", tryit("us10y", lambda: fred_series("DGS10", s_d)), 400)
    put("usBase", "미국 기준금리(상단)", "%", "D", tryit("usBase", lambda: fred_series("DFEDTARU", s_d)), 400)
    put("vix", "VIX (미국 변동성지수)", "", "D", tryit("vix", lambda: fred_series("VIXCLS", s_d)), 400)
    cpi = tryit("usCpi", lambda: fred_series("CPIAUCSL", s_m))
    put("usCpi", "미국 소비자물가(전년비)", "%", "M", to_yoy(cpi) if cpi else None, 30)

    fx = None
    if ecos_key:
        fx = tryit("usdkrw(ECOS)", lambda: ecos_series(ecos_key, "731Y001", "D", sd, e_d, "0000001"))
    if not fx:
        fx = tryit("usdkrw(FRED)", lambda: fred_series("DEXKOUS", s_d))
    put("usdkrw", "원/달러 환율", "원", "D", fx, 400)

    if ecos_key:
        put("krBase", "한국 기준금리", "%", "D", tryit("krBase", lambda: ecos_series(ecos_key, "722Y001", "D", sd, e_d, "0101000")), 400)
        put("kr3y", "국고채 3년", "%", "D", tryit("kr3y", lambda: ecos_series(ecos_key, "817Y002", "D", sd, e_d, "010200000")), 400)
        put("kr10y", "국고채 10년", "%", "D", tryit("kr10y", lambda: ecos_series(ecos_key, "817Y002", "D", sd, e_d, "010210000")), 400)
        kc = tryit("krCpi", lambda: ecos_series(ecos_key, "901Y009", "M", sm, e_m, "0"))
        put("krCpi", "한국 소비자물가(전년비)", "%", "M", to_yoy(kc) if kc else None, 30)
    else:
        log("  ECOS_KEY가 없어 한국 기준금리·국고채·물가는 건너뜁니다.")

    if not series:
        raise RuntimeError("가져온 매크로 시계열이 없습니다.")
    asof = max(s["pts"][-1][0] for s in series.values())
    os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
    tmp = out_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"asof": asof, "series": series}, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, out_path)
    log(f"macro.json 저장: 지표 {len(series)}개, 기준일 {asof}")


# ----------------------------------------------------------------------------
# 3) 보유종목 뉴스 (Google News RSS, 제목·출처·날짜·링크만 저장)
# ----------------------------------------------------------------------------
def read_watchlist(path):
    """data/watchlist.txt: 한 줄에 종목명 하나 (앞에 '코드 ' 를 붙여도 됨, # 은 주석)."""
    out = []
    if not os.path.exists(path):
        return out
    with open(path, encoding="utf-8-sig") as f:
        for line in f:
            t = line.split("#")[0].strip()
            if not t:
                continue
            p = t.split(None, 1)
            if len(p) == 2 and p[0].isdigit():
                out.append((p[0].zfill(6), p[1].strip()))
            else:
                out.append(("", t))
    return out


def parse_news_rss(xml_text, limit=5):
    import email.utils
    import xml.etree.ElementTree as ET
    items, seen = [], set()
    root = ET.fromstring(xml_text)
    for it in root.iter("item"):
        title = (it.findtext("title") or "").strip()
        link = (it.findtext("link") or "").strip()
        src_el = it.find("source")
        src = (src_el.text or "").strip() if src_el is not None else ""
        if src and title.endswith(" - " + src):
            title = title[: -len(src) - 3].strip()
        if not title or not link.startswith("http") or title in seen:
            continue
        seen.add(title)
        try:
            d = email.utils.parsedate_to_datetime(it.findtext("pubDate")).astimezone(KST).strftime("%Y-%m-%d")
        except Exception:  # noqa: BLE001
            d = ""
        items.append({"t": title, "u": link, "s": src, "d": d})
        if len(items) >= limit:
            break
    return items


def clean_html(t):
    import html
    import re
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", "", t or ""))).strip()


def naver_hub_news(name, cid, secret, http, per=5):
    """NAVER API HUB 뉴스 검색: 제목·요약(description)·원문 링크·발행시각. 최근순 30건 중 종목명이 들어간 최신 기사."""
    import email.utils
    import urllib.parse
    url = "https://naverapihub.apigw.ntruss.com/search/v1/news?" + urllib.parse.urlencode({"query": name, "display": 30, "start": 1, "sort": "date", "format": "json"})
    data = json.loads(http(url, headers={"X-NCP-APIGW-API-KEY-ID": cid, "X-NCP-APIGW-API-KEY": secret}))
    today = dt.datetime.now(KST).date()
    keyn = name.replace(" ", "").lower()
    items, seen, n7 = [], set(), 0
    for it in data.get("items", []):
        title, desc = clean_html(it.get("title")), clean_html(it.get("description"))
        if not title or title in seen:
            continue
        if keyn not in (title + desc).replace(" ", "").lower():
            continue
        seen.add(title)
        try:
            d = email.utils.parsedate_to_datetime(it.get("pubDate")).astimezone(KST).date()
        except Exception:  # noqa: BLE001
            d = None
        if d and (today - d).days <= 7:
            n7 += 1
        link = it.get("link") or it.get("originallink") or ""
        if not link.startswith("http"):
            continue
        src = urllib.parse.urlparse(it.get("originallink") or link).netloc.replace("www.", "")
        items.append({"t": title, "u": link, "s": src, "d": d.strftime("%Y-%m-%d") if d else "", "m": desc[:140]})
    return {"items": items[:per], "n7": n7}


def fetch_news(out_path, watch_path, per=5, pause=0.5, http=None, hub=None):
    import urllib.parse
    http = http or http_get
    if hub is None:
        cid, sec = os.environ.get("NAVER_HUB_ID"), os.environ.get("NAVER_HUB_SECRET")
        hub = (cid, sec) if cid and sec else None
    log("  뉴스 출처: " + ("NAVER API HUB (실패 시 Google News로 대체)" if hub else "Google News RSS (NAVER_HUB_ID/SECRET 없음)"))
    wl = read_watchlist(watch_path)
    if not wl:
        log(f"  {watch_path} 가 없거나 비어 있어 뉴스를 건너뜁니다. (한 줄에 종목명 하나씩 적어 올리세요)")
        return False
    res, fail = {}, 0
    for code, name in wl[:60]:
        if hub:
            try:
                r = naver_hub_news(name, hub[0], hub[1], http, per)
                if r["items"]:
                    res[code or name] = {"name": name, "src": "naver", **r}
                    time.sleep(pause)
                    continue
            except Exception as e:  # noqa: BLE001
                log(f"  [NAVER 실패→Google] {name}: {type(e).__name__} {str(e)[:80]}")
        q = urllib.parse.quote(f'"{name}" when:14d')
        url = f"https://news.google.com/rss/search?q={q}&hl=ko&gl=KR&ceid=KR:ko"
        try:
            res[code or name] = {"name": name, "items": parse_news_rss(http(url), per)}
        except Exception as e:  # noqa: BLE001
            fail += 1
            log(f"  [뉴스 실패] {name}: {e}")
        time.sleep(pause)
    if not res:
        raise RuntimeError("뉴스를 한 건도 가져오지 못했습니다. 기존 파일을 유지합니다.")
    os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
    tmp = out_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"asof": dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M"), "stocks": res}, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, out_path)
    log(f"news.json 저장: {len(res)}종목 (실패 {fail})")
    return True


# ----------------------------------------------------------------------------
# 4) 주요 공시 (OpenDART: 고유번호 목록 → 종목코드 연결 → 공시검색)
# ----------------------------------------------------------------------------
DART_API = "https://opendart.fss.or.kr/api"
# 보고서명에 들어 있는 말로 공시 성격을 분류 (앞에서부터 먼저 맞는 것)
DART_KINDS = [
    ("risk", "위험", ("상장폐지", "관리종목", "횡령", "배임", "감사의견", "불성실공시", "거래정지", "회생", "파산", "부도", "소송", "투자주의")),
    ("fund", "자금조달", ("유상증자", "전환사채", "교환사채", "신주인수권", "감자", "무상증자")),
    ("back", "주주환원", ("자기주식", "배당", "주식소각")),
    ("earn", "실적", ("영업(잠정)실적", "잠정실적", "실적", "손익구조")),
    ("deal", "계약·투자", ("단일판매", "공급계약", "시설투자", "신규시설", "타법인주식", "유형자산")),
    ("mna", "지배구조", ("합병", "분할", "영업양수", "영업양도", "최대주주", "주식교환", "공개매수", "경영권")),
    ("rep", "정기보고서", ("사업보고서", "분기보고서", "반기보고서")),
]


def dart_kind(name):
    for k, label, words in DART_KINDS:
        if any(w in name for w in words):
            return k, label
    return "etc", "공시"


def dart_corp_map(key, get_bytes):
    """corpCode.xml(ZIP) → ({종목코드: 고유번호}, {회사명: (고유번호, 종목코드)}) — 상장사만."""
    import io
    import xml.etree.ElementTree as ET
    import zipfile
    raw = get_bytes(f"{DART_API}/corpCode.xml?crtfc_key={key}")
    try:
        z = zipfile.ZipFile(io.BytesIO(raw))
    except zipfile.BadZipFile:
        raise RuntimeError("고유번호 파일을 받지 못했습니다(키 오류·한도 초과 가능): " + raw[:120].decode("utf-8", "replace").replace(key, "***"))
    by_code, by_name = {}, {}
    for el in ET.fromstring(z.read("CORPCODE.xml")).iter("list"):
        sc = (el.findtext("stock_code") or "").strip()
        cc = (el.findtext("corp_code") or "").strip()
        if not sc or not cc:
            continue
        by_code[sc] = cc
        by_name.setdefault((el.findtext("corp_name") or "").strip(), (cc, sc))
    return by_code, by_name


def fetch_dart(out_path, watch_path, key, days=30, per=5, pause=0.2, get_bytes=None, get_text=None):
    import urllib.parse
    get_bytes = get_bytes or http_bytes
    get_text = get_text or http_get
    wl = read_watchlist(watch_path)
    if not wl:
        log(f"  {watch_path} 가 없거나 비어 있어 공시를 건너뜁니다.")
        return False
    by_code, by_name = dart_corp_map(key, get_bytes)
    log(f"  상장사 고유번호 {len(by_code)}건 확인")
    today = dt.datetime.now(KST).date()
    bgn, end = (today - dt.timedelta(days=days)).strftime("%Y%m%d"), today.strftime("%Y%m%d")
    res, skipped = {}, []
    for code, name in wl[:60]:
        cc, sc = by_code.get(code), code
        if not cc and name in by_name:
            cc, sc = by_name[name]
        if not cc:
            skipped.append(name)  # ETF·비상장은 공시 대상이 아님
            continue
        q = urllib.parse.urlencode({"crtfc_key": key, "corp_code": cc, "bgn_de": bgn, "end_de": end, "page_count": 30})
        data = json.loads(get_text(f"{DART_API}/list.json?{q}"))
        st = data.get("status")
        if st == "013":
            res[sc] = {"name": name, "items": []}
        elif st != "000":
            raise RuntimeError(f"DART 오류 {st}: {data.get('message', '')}")
        else:
            items = []
            for it in data.get("list", []):
                nm = (it.get("report_nm") or "").strip()
                if not nm or not it.get("rcept_no"):
                    continue
                k, label = dart_kind(nm)
                d = it.get("rcept_dt") or ""
                items.append({"t": nm, "u": f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={it['rcept_no']}", "d": f"{d[:4]}-{d[4:6]}-{d[6:8]}" if len(d) == 8 else d, "k": k, "l": label, "f": (it.get("flr_nm") or "").strip()})
            # 정기보고서·기타보다 중요한 공시를 앞에, 같은 중요도면 최신순
            order = {"risk": 0, "fund": 1, "back": 2, "earn": 2, "deal": 2, "mna": 2, "etc": 3, "rep": 4}
            items.sort(key=lambda x: x["d"], reverse=True)
            items.sort(key=lambda x: order.get(x["k"], 3))
            res[sc] = {"name": name, "items": items[:per], "n": len(items)}
        time.sleep(pause)
    if skipped:
        log(f"  공시 대상이 아니어서 건너뜀(ETF·비상장 등): {', '.join(skipped[:10])}{' …' if len(skipped) > 10 else ''}")
    if not res:
        raise RuntimeError("공시를 조회할 상장사가 하나도 없습니다.")
    os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
    tmp = out_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"asof": dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M"), "days": days, "stocks": res}, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, out_path)
    log(f"dart.json 저장: {len(res)}종목")
    return True


# ----------------------------------------------------------------------------
# 5) 밸류에이션 자동 계산 (OpenDART 재무 + FDR 시가총액 → PER·PBR·ROE)
# ----------------------------------------------------------------------------
class DartLimit(RuntimeError):
    pass


def _amt(x):
    """'1,234' / '(1,234)' / '-1,234' → 정수, 값이 없으면 None."""
    t = str(x or "").replace(",", "").replace(" ", "")
    if not t or t == "-":
        return None
    neg = t.startswith("(") and t.endswith(")")
    t = t.strip("()")
    try:
        v = int(float(t))
    except ValueError:
        return None
    return -v if neg else v


def _dart_rows(url, get_text):
    data = json.loads(get_text(url))
    st = data.get("status")
    if st == "013":
        return []
    if st == "020":
        raise DartLimit("DART 하루 호출 한도(20,000회)를 넘었습니다.")
    if st != "000":
        raise RuntimeError(f"DART 오류 {st}: {data.get('message', '')}")
    return data.get("list", [])


def dart_pick(rows):
    """한 회사의 주요계정 행들 → (당기순이익, 자본총계, 'C'|'O'). 연결(CFS) 우선, 없으면 개별(OFS)."""
    best = {}
    for r in rows:
        if r.get("currency") not in (None, "", "KRW"):
            continue
        fs = r.get("fs_div") or "OFS"
        nm = (r.get("account_nm") or "").replace(" ", "")
        v = _amt(r.get("thstrm_amount"))
        if v is None:
            continue
        d = best.setdefault(fs, {})
        if nm == "자본총계":
            d["eq"] = v
        elif nm.startswith("당기순이익") or nm.startswith("당기순손실") or nm == "분기순이익" or nm == "반기순이익":
            d.setdefault("ni", v)
    for fs, tag in (("CFS", "C"), ("OFS", "O")):
        d = best.get(fs)
        if d and "eq" in d and "ni" in d:
            return d["ni"], d["eq"], tag
    return None


def dart_financials(corp_codes, fy, key, get_text, pause=0.3, batch=100, stock_of=None, pick=None):
    """{corp_code: (순이익, 자본총계, 구분)}. 다중회사 주요계정(100개씩) 우선, 실패하면 회사별 조회로 대체."""
    import urllib.parse
    out = {}
    for i in range(0, len(corp_codes), batch):
        chunk = corp_codes[i:i + batch]
        rows_by = {}
        q = urllib.parse.urlencode({"crtfc_key": key, "corp_code": ",".join(chunk), "bsns_year": fy, "reprt_code": "11011"})
        try:
            for r in _dart_rows(f"{DART_API}/fnlttMultiAcnt.json?{q}", get_text):
                cc = r.get("corp_code") or (stock_of or {}).get(r.get("stock_code"))
                if cc:
                    rows_by.setdefault(cc, []).append(r)
        except DartLimit:
            raise
        except Exception as e:  # noqa: BLE001
            log(f"  [다중회사 조회 실패→회사별 조회로 대체] {fy}년 {i // batch + 1}번째 묶음: {str(e).replace(key, '***')[:80]}")
            for cc in chunk:
                q1 = urllib.parse.urlencode({"crtfc_key": key, "corp_code": cc, "bsns_year": fy, "reprt_code": "11011"})
                try:
                    rows_by[cc] = _dart_rows(f"{DART_API}/fnlttSinglAcnt.json?{q1}", get_text)
                except DartLimit:
                    raise
                except Exception:  # noqa: BLE001
                    pass
                time.sleep(pause / 2)
        for cc, rows in rows_by.items():
            got = (pick or dart_pick)(rows)
            if got:
                out[cc] = got
        time.sleep(pause)
    return out


def valuation_metrics(marcap, ni, eq):
    """PER·PBR·ROE. 적자(PER)·자본잠식(PBR)은 -1로 표시."""
    per = round(min(marcap / ni, 9999), 2) if ni > 0 else -1
    if eq > 0:
        return per, round(marcap / eq, 2), round(ni / eq * 100, 1)
    return per, -1, None


def fetch_valuation(out_path, key, fdr=None, get_bytes=None, get_text=None, pause=0.3, year=None):
    get_bytes = get_bytes or http_bytes
    get_text = get_text or http_get
    if fdr is None:
        import FinanceDataReader as fdr  # noqa: N813
    lst = retry(lambda: fdr.StockListing("KRX"), what="KRX 종목 목록(시가총액)")
    code_col = "Code" if "Code" in lst.columns else "Symbol"
    if "Marcap" not in lst.columns:
        raise RuntimeError("종목 목록에 시가총액(Marcap) 열이 없습니다.")
    rows = [(str(r[code_col]).zfill(6), str(r.get("Name", "")), float(r["Marcap"] or 0)) for _, r in lst.iterrows()]
    caps = {c: m for c, n, m in rows if m > 0}
    names = {c: n for c, n, m in rows}
    # 우선주는 같은 회사의 보통주 시가총액에 합산 (코드 앞 5자리가 같고 이름이 '보통주명 + …우…')
    for c, n, m in rows:
        if m > 0 and c[5] != "0":
            base = c[:5] + "0"
            bn = names.get(base)
            if bn and n.startswith(bn) and "우" in n[len(bn):] and base in caps:
                caps[base] += m
    by_code, _ = dart_corp_map(key, get_bytes)
    codes = [c for c in by_code if c in caps]
    log(f"  재무 조회 대상 {len(codes)}종목 (상장사 {len(by_code)}건 중 시가총액 확인분)")
    stock_of = {v: k for k, v in by_code.items()}
    y = year or dt.datetime.now(KST).year - 1
    fin, fy_of = {}, {}
    for fy in (y, y - 1):  # 직전 사업연도 우선, 아직 사업보고서가 없는 회사는 그 전 해로 대체
        todo = [by_code[c] for c in codes if by_code[c] not in fin]
        if not todo:
            break
        got = dart_financials(todo, str(fy), key, get_text, pause=pause, stock_of=stock_of)
        for cc, v in got.items():
            fin[cc] = v
            fy_of[cc] = fy
        log(f"  {fy}년 사업보고서: {len(got)}/{len(todo)}종목 확보")
    res = {}
    for c in codes:
        cc = by_code[c]
        if cc in fin:
            ni, eq, tag = fin[cc]
            per, pbr, roe = valuation_metrics(caps[c], ni, eq)
            res[c] = [per, pbr, roe, fy_of[cc], tag]
    if not res:
        raise RuntimeError("밸류에이션을 한 종목도 계산하지 못했습니다. 기존 파일을 유지합니다.")
    pers = sorted(v[0] for v in res.values() if v[0] > 0)
    pbrs = sorted(v[1] for v in res.values() if v[1] > 0)
    if pers and pbrs:
        mp, mb = pers[len(pers) // 2], pbrs[len(pbrs) // 2]
        log(f"  점검: PER 중앙값 {mp:.1f}배 · PBR 중앙값 {mb:.2f}배 (보통 PER 5~30, PBR 0.5~3 사이면 정상, 이 범위를 크게 벗어나면 알려 주세요)")
    os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
    tmp = out_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"asof": dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M"), "stocks": res}, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, out_path)
    log(f"valuation.json 저장: {len(res)}종목")
    return True


# ---- 재무 확장(성장률·부채비율·영업현금흐름) + 배당 → fundamental.json ----
def _num(x):
    """'12.5' / '1,234' / '-' → float, 값이 없으면 None."""
    t = str(x or "").replace(",", "").replace(" ", "").replace("%", "")
    if not t or t == "-":
        return None
    neg = t.startswith("(") and t.endswith(")")
    try:
        v = float(t.strip("()"))
    except ValueError:
        return None
    return -v if neg else v


def dart_fund_pick(rows):
    """주요계정 행들 → 매출·영업이익·순이익의 (당기, 전기), 부채총계, 자본총계. 연결(CFS) 우선."""
    best = {}
    for r in rows:
        if r.get("currency") not in (None, "", "KRW"):
            continue
        fs = r.get("fs_div") or "OFS"
        nm = (r.get("account_nm") or "").replace(" ", "")
        cur, prev = _amt(r.get("thstrm_amount")), _amt(r.get("frmtrm_amount"))
        if cur is None:
            continue
        d = best.setdefault(fs, {})
        if nm in ("매출액", "수익(매출액)", "영업수익", "매출") or nm.startswith("매출액("):
            d.setdefault("rev", (cur, prev))
        elif nm.startswith("영업이익") or nm.startswith("영업손실"):
            d.setdefault("op", (cur, prev))
        elif nm == "부채총계":
            d["liab"] = cur
        elif nm == "자본총계":
            d["eq"] = cur
        elif nm.startswith("당기순이익") or nm.startswith("당기순손실"):
            d.setdefault("ni", (cur, prev))
    for fs, tag in (("CFS", "C"), ("OFS", "O")):
        d = best.get(fs)
        if d and "eq" in d and ("rev" in d or "op" in d):
            d["tag"] = tag
            return d
    return None


def _growth(pair):
    if not pair or pair[1] is None or pair[1] <= 0:
        return None
    return round((pair[0] / pair[1] - 1) * 100, 1)


def dart_div_pick(rows):
    """배당에 관한 사항 → {'dps': [당기, 전기, 전전기 보통주 주당 현금배당금(원)], 'po': 현금배당성향(%)}. 값이 없으면 None."""
    dps = po = None
    for r in rows:
        se = (r.get("se") or "").replace(" ", "")
        stk = (r.get("stock_knd") or "").replace(" ", "")
        if dps is None and "주당현금배당금" in se and (stk == "" or "보통" in stk):
            v = [_num(r.get("thstrm")), _num(r.get("frmtrm")), _num(r.get("lwfr"))]
            if any(x is not None for x in v):
                dps = [int(x or 0) for x in v]
        elif "현금배당성향" in se and po is None:
            po = _num(r.get("thstrm"))
    if dps is None and po is None:
        return None
    out = {}
    if dps is not None:
        out["dps"] = dps
    if po is not None:
        out["po"] = round(po, 1)
    return out


def dart_ocf(rows):
    """전체 재무제표에서 영업활동현금흐름(원)을 찾습니다."""
    for r in rows:
        nm = (r.get("account_nm") or "").replace(" ", "")
        if r.get("sj_div") in ("CF", None, "") and "영업활동" in nm and "현금흐름" in nm:
            v = _amt(r.get("thstrm_amount"))
            if v is not None:
                return v
    return None


def fetch_fundamental(out_path, key, fdr=None, get_bytes=None, get_text=None, pause=0.05, year=None, ocf_top=1000,
                      budget_min=45, workers=6, today=None, refresh_days=14):
    """성장률·부채비율·영업이익률(주요계정, 100개씩), 배당(회사별), 영업현금흐름(시총 상위 ocf_top개, 회사별) → fundamental.json.

    사업보고서 값은 1년에 한 번만 바뀌므로 매번 전부 받지 않습니다.
      - 직전 사업연도(y) 자료를 이미 받은 종목은 다시 조회하지 않습니다.
      - 아직 y년 보고서가 없는 종목은 refresh_days(+종목별 0~6일 분산)마다 한 번만 다시 확인합니다.
      - 회사별 조회는 workers개 스레드로 동시에 하고, budget_min분이 지나면 지금까지 받은 값을 저장하고 멈춥니다(남은 종목은 다음 실행에서 이어서).
      - 네트워크 오류가 난 종목은 '확인함' 표시를 하지 않아 다음 실행에서 다시 시도합니다."""
    import threading
    import urllib.parse
    from concurrent.futures import ThreadPoolExecutor
    get_bytes = get_bytes or http_bytes
    get_text = get_text or http_get
    if fdr is None:
        import FinanceDataReader as fdr  # noqa: N813
    today = today or dt.datetime.now(KST).date()
    lst = retry(lambda: fdr.StockListing("KRX"), what="KRX 종목 목록(시가총액)")
    code_col = "Code" if "Code" in lst.columns else "Symbol"
    caps = {str(r[code_col]).zfill(6): float(r["Marcap"] or 0) for _, r in lst.iterrows()}
    by_code, _ = dart_corp_map(key, get_bytes)
    codes = [c for c in by_code if caps.get(c, 0) > 0 and c[5] == "0"]  # 보통주만 (우선주는 같은 회사의 값이라 생략)
    stock_of = {v: k for k, v in by_code.items()}
    y = year or today.year - 1
    old, old_asof = {}, None
    try:
        with open(out_path, encoding="utf-8") as f:
            j = json.load(f)
        old, old_asof = j.get("stocks", {}), str(j.get("asof", ""))[:10]
        if j.get("v") == 2:
            old_asof = None  # 새 형식: 확인 날짜(ck)가 없는 종목은 아직 확인 전
    except Exception:  # noqa: BLE001
        pass

    def checked_on(e):
        ck = e.get("ck") or (old_asof if e.get("fy") else None)  # ck가 없는 이전 파일의 값은 파일 갱신일에 확인한 것으로 봅니다
        try:
            return dt.date.fromisoformat(ck) if ck else None
        except ValueError:
            return None

    def is_due(c):
        e = old.get(c)
        if not e:
            return True
        ck = checked_on(e)
        if ck is None:
            return True
        if e.get("fy") == y:
            return False  # y년 보고서 값은 확정
        return (today - ck).days >= refresh_days + int(c) % 7

    due = [c for c in codes if is_due(c)]
    log(f"  재무 확장 대상: 전체 {len(codes)}종목 중 새로 받을 종목 {len(due)}개 (나머지는 이전 값 유지)")
    if not due and old:
        log("  새로 받을 종목이 없어 fundamental.json을 그대로 둡니다.")
        return True
    res = {c: dict(v) for c, v in old.items()}
    limit_hit = threading.Event()
    # 1) 주요계정 (100개씩)
    fin, fy_of = {}, {}
    try:
        for fy in (y, y - 1):
            todo = [by_code[c] for c in due if by_code[c] not in fin]
            if not todo:
                break
            got = dart_financials(todo, str(fy), key, get_text, pause=pause, stock_of=stock_of, pick=dart_fund_pick)
            for cc, v in got.items():
                fin[cc] = v
                fy_of[cc] = fy
            log(f"  {fy}년 재무 확장: {len(got)}/{len(todo)}종목")
    except DartLimit as e:
        limit_hit.set()
        log(f"  [한도] {e} 지금까지 받은 값만 저장합니다.")
    for c in due:
        d = fin.get(by_code[c])
        if not d:
            if not limit_hit.is_set() and c not in res:
                res[c] = {"ck": today.isoformat()}  # 재무 자료가 없는 종목(신규 상장 등)도 확인한 날짜를 남겨 매일 다시 묻지 않음
            continue
        e = {"fy": fy_of[by_code[c]]}
        if "rev" in d:
            e["rg"] = _growth(d["rev"])
            e["rv"] = round(d["rev"][0] / 1e8)
        if "op" in d:
            e["og"] = _growth(d["op"])
            if "rev" in d and d["rev"][0] > 0:
                e["om"] = round(d["op"][0] / d["rev"][0] * 100, 1)
        if "ni" in d:
            e["ni"] = round(d["ni"][0] / 1e8)
        if d.get("eq") is not None and "liab" in d:
            e["dr"] = round(d["liab"] / d["eq"] * 100, 1) if d["eq"] > 0 else 999.0
        keep = {k: v for k, v in res.get(c, {}).items() if k in ("dps", "po", "oc")}  # ck는 배당·현금흐름까지 끝나야 새로 기록
        res[c] = dict(keep, **{k: v for k, v in e.items() if v is not None})
    # 2) 배당 + 3) 영업현금흐름 (회사별, 동시 조회)
    ocf_set = set(sorted((c for c in codes if c in res or c in due), key=lambda c: -caps.get(c, 0))[:ocf_top])
    deadline = time.time() + budget_min * 60
    stats = {"div": 0, "ocf": 0, "done": 0, "err": 0}
    lock = threading.Lock()

    def work(c):
        if limit_hit.is_set() or time.time() > deadline or c not in res:
            return None
        if "fy" not in res[c]:
            return c, {}, False
        cc, fy0 = by_code[c], res[c]["fy"]
        out, failed = {}, False
        try:
            for fy in (y, y - 1):
                q = urllib.parse.urlencode({"crtfc_key": key, "corp_code": cc, "bsns_year": fy, "reprt_code": "11011"})
                try:
                    rows = _dart_rows(f"{DART_API}/alotMatter.json?{q}", get_text)
                except DartLimit:
                    raise
                except Exception:  # noqa: BLE001
                    rows, failed = [], True
                time.sleep(pause)
                got = dart_div_pick(rows) if rows else None
                if got:
                    out.update(got)
                    break
            if c in ocf_set:
                for fsd in ("CFS", "OFS"):
                    q = urllib.parse.urlencode({"crtfc_key": key, "corp_code": cc, "bsns_year": fy0, "reprt_code": "11011", "fs_div": fsd})
                    try:
                        rows = _dart_rows(f"{DART_API}/fnlttSinglAcntAll.json?{q}", get_text)
                    except DartLimit:
                        raise
                    except Exception:  # noqa: BLE001
                        rows, failed = [], True
                    time.sleep(pause)
                    v = dart_ocf(rows) if rows else None
                    if v is not None:
                        out["oc"] = round(v / 1e8)
                        break
        except DartLimit as e:
            if not limit_hit.is_set():
                log(f"  [한도] {e} 지금까지 받은 값만 저장합니다.")
            limit_hit.set()
            return None
        return c, out, failed

    todo = [c for c in due if c in res]
    done = 0
    with ThreadPoolExecutor(max_workers=max(1, workers)) as ex:
        for r in ex.map(work, todo):
            if r is None:
                continue
            c, out, failed = r
            if not failed:
                for k in ("dps", "po"):
                    if k not in out:
                        res[c].pop(k, None)  # 배당 자료가 없어졌으면 지움(영업현금흐름은 이전 값 유지)
            res[c].update(out)
            if "dps" in out:
                stats["div"] += 1
            if "oc" in out:
                stats["ocf"] += 1
            if failed:
                stats["err"] += 1
            else:
                res[c]["ck"] = today.isoformat()
                stats["done"] += 1
            done += 1
            if done % 300 == 0:
                log(f"  ... {done}/{len(todo)}종목 처리")
    left = len(todo) - done
    log(f"  배당 자료 {stats['div']}종목, 영업현금흐름 {stats['ocf']}종목 (확인 완료 {stats['done']}, 오류 {stats['err']}, 시간·한도로 남은 종목 {left})")
    if time.time() > deadline and left:
        log(f"  [시간 제한] {budget_min}분이 지나 남은 {left}종목은 다음 실행에서 이어서 받습니다.")
    if not any("fy" in v for v in res.values()):
        raise RuntimeError("재무 확장 자료를 한 종목도 받지 못했습니다. 기존 파일을 유지합니다.")
    os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
    tmp = out_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"v": 2, "asof": dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M"), "stocks": res}, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, out_path)
    log(f"fundamental.json 저장: {len(res)}종목")
    return True


# ---- DART 이벤트(자사주 취득 · 시설투자 · 타법인 지분 취득) -> 투자 아이디어 후보 ----
# 공시목록(list.json)은 회사코드 없이 조회하면 최근 3개월까지만 가능하고, 공시 제목(report_nm)만 제공합니다.
EVENT_RULES = [  # (종류, 라벨, 포함 단어, 제외 단어)
    ("buyback", "자사주 취득", ("자기주식취득결정", "자기주식 취득 결정", "자기주식취득신탁계약체결"), ("처분", "해지", "결과보고")),
    ("capex", "시설투자", ("신규시설투자", "유형자산양수결정", "유형자산 양수 결정", "유형자산취득결정"), ("처분", "양도")),
    ("stake", "타법인 지분 취득", ("타법인주식및출자증권취득결정", "타법인 주식 및 출자증권 취득 결정"), ("처분",)),
]


def event_kind(name):
    n = (name or "").replace(" ", "")
    for k, label, inc, exc in EVENT_RULES:
        if any(w.replace(" ", "") in n for w in inc) and not any(w in n for w in exc):
            return k, label
    return None, None


def parse_deposit_html(html):
    """네이버 증시자금동향 표 → [(YYYY-MM-DD, 고객예탁금(억원), 신용잔고(억원)), ...]
    머리글(고객예탁금·신용잔고)의 위치를 colspan까지 계산해 찾고, 못 찾으면 추측하지 않고 빈 목록을 돌려줍니다."""
    import re
    def cells(tr, tags="th|td"):
        out = []
        for m in re.finditer(r"<(%s)([^>]*)>(.*?)</\1>" % tags, tr, re.S | re.I):
            cs = re.search(r"colspan\s*=\s*[\"']?(\d+)", m.group(2), re.I)
            txt = re.sub(r"<[^>]+>", "", m.group(3)).replace("&nbsp;", " ").strip()
            out.append((txt, int(cs.group(1)) if cs else 1))
        return out
    trs = re.findall(r"<tr[^>]*>(.*?)</tr>", html, re.S | re.I)
    dep_i = cr_i = None
    rows = []
    for tr in trs:
        cs = cells(tr)
        if not cs:
            continue
        txts = [c[0] for c in cs]
        if dep_i is None and any("고객예탁금" in t for t in txts) and any("신용" in t for t in txts):
            pos = 0
            for t, span in cs:
                if "고객예탁금" in t and dep_i is None:
                    dep_i = pos
                if "신용" in t and cr_i is None:
                    cr_i = pos
                pos += span
            continue
        m = re.match(r"^(\d{2,4})[.\-/](\d{2})[.\-/](\d{2})$", txts[0])
        if not m:
            continue
        if dep_i is None:  # 머리글을 못 찾은 경우: 값의 크기(예탁금 10조~1000조, 신용잔고는 그 다음 큰 값)로 판단
            big = []
            for t, _sp in cs[1:]:
                try:
                    v = float(re.sub(r"[,\s]", "", t))
                except ValueError:
                    continue
                if 1e5 <= v <= 1e7:
                    big.append(v)
            if big:
                y = int(m.group(1)); y = y + 2000 if y < 100 else y
                rows.append((f"{y:04d}-{m.group(2)}-{m.group(3)}", big[0], big[1] if len(big) > 1 else None))
            continue
        y = int(m.group(1)); y = y + 2000 if y < 100 else y
        nums = []
        for t, span in cs:
            v = re.sub(r"[,\s]", "", t)
            try:
                nums.append(float(v))
            except ValueError:
                nums.append(None)
        try:
            dep, cr = nums[dep_i], nums[cr_i] if cr_i is not None else None
        except IndexError:
            continue
        if dep is None or not (1e4 <= dep <= 1e7):
            continue  # 억원 단위로 1조~1000조 범위를 벗어나면 잘못 읽은 것으로 보고 버림
        rows.append((f"{y:04d}-{m.group(2)}-{m.group(3)}", dep, cr if cr and cr > 0 else None))
    return rows


def _deposit_debug(path, note, raw=None):
    """실패 원인을 파악할 수 있도록 받은 내용의 일부를 data/deposit_debug.txt에 남깁니다(성공하면 지움)."""
    import re
    try:
        lines = [note]
        if raw is not None:
            try:
                html = raw.decode("euc-kr", "replace")
            except Exception:  # noqa: BLE001
                html = raw.decode("utf-8", "replace")
            lines.append(f"받은 크기: {len(raw)}바이트")
            lines.append("th: " + " | ".join(re.sub(r"<[^>]+>", "", x).strip() for x in re.findall(r"<th[^>]*>(.*?)</th>", html, re.S | re.I))[:600])
            trs = re.findall(r"<tr[^>]*>(.*?)</tr>", html, re.S | re.I)
            lines.append(f"tr 개수: {len(trs)}")
            for tr in trs[:12]:
                lines.append("tr: " + " | ".join(re.sub(r"<[^>]+>", "", x).strip() for x in re.findall(r"<t[hd][^>]*>(.*?)</t[hd]>", tr, re.S | re.I))[:300])
            lines.append("본문 앞부분: " + re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html))[:500])
        with open(path, "w", encoding="utf-8") as f:
            f.write("\n".join(lines))
    except Exception:  # noqa: BLE001
        pass


def parse_freesis(txt):
    """금융투자협회 FreeSIS 응답(JSON)에서 (날짜, 예탁금 억원, 신용잔고 억원|None) 목록을 뽑습니다. 단위는 백만원으로 보고 억원으로 환산."""
    d = json.loads(txt)
    recs = None
    for k, v in d.items():
        if isinstance(v, list) and v and isinstance(v[0], dict):
            recs = v
            break
    rows = []
    for r in recs or []:
        ds = str(r.get("TMPV1") or r.get("tmpV1") or "")
        if len(ds) != 8 or not ds.isdigit():
            continue
        def num(key):
            try:
                return float(str(r.get(key)).replace(",", ""))
            except (TypeError, ValueError):
                return None
        dep = num("TMPV2")
        if dep is None:
            continue
        dep = dep / 100.0  # 백만원 -> 억원
        if not (1e4 <= dep <= 1e7):
            continue
        rows.append((f"{ds[:4]}-{ds[4:6]}-{ds[6:]}", dep, None))
    return rows


def _freesis(days, post=None, trace=None):
    """FreeSIS에서 예탁금 받기. 요청 형태를 몇 가지로 바꿔 보고, 각 응답의 앞부분을 trace 목록에 남깁니다."""
    trace = trace if trace is not None else []
    def _post(url, body, variant):
        h = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
             "Accept": "application/json, text/javascript, */*; q=0.01", "Accept-Language": "ko-KR,ko;q=0.9",
             "Referer": "https://freesis.kofia.or.kr/stat/FreeSIS.do?parentDivId=MSIS10000000000000&serviceId=STATSCU0100000070",
             "Origin": "https://freesis.kofia.or.kr"}
        if variant == 0:
            h["Content-Type"] = "application/json; charset=UTF-8"; h["X-Requested-With"] = "XMLHttpRequest"; data = body
        else:
            h["Content-Type"] = "application/json"; data = body
        req = urllib.request.Request(url, data=data.encode("utf-8"), headers=h)
        try:
            with urllib.request.urlopen(req, timeout=40) as r:
                trace.append(f"  FreeSIS 변형{variant}: HTTP {r.status} {r.headers.get('Content-Type')}")
                return r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            body_txt = ""
            try:
                body_txt = e.read().decode("utf-8", "replace")[:600]
            except Exception:  # noqa: BLE001
                pass
            trace.append(f"  FreeSIS 변형{variant}: HTTP {e.code} 본문: {body_txt!r}")
            raise
    end = dt.datetime.now(KST).date()
    bgn = end - dt.timedelta(days=days)
    last = None
    for variant in (0, 1):
        for obj in ("STATSCU0100000070",):
            body = json.dumps({"dmSearch": {"tmpV40": "1000000", "tmpV41": "1", "tmpV1": "D", "tmpV45": bgn.strftime("%Y%m%d"),
                                            "tmpV46": end.strftime("%Y%m%d"), "OBJ_NM": obj}})
            try:
                txt = post("https://freesis.kofia.or.kr/meta/getMetaDataList.do", body) if post else _post("https://freesis.kofia.or.kr/meta/getMetaDataList.do", body, variant)
            except Exception as e:  # noqa: BLE001
                last = e
                continue
            try:
                rows = parse_freesis(txt)
            except Exception as e:  # noqa: BLE001
                trace.append(f"  FreeSIS 변형{variant} 해석 실패({e!r}). 응답 앞부분: {txt[:500]!r}")
                last = e
                continue
            if rows:
                return txt, rows
            trace.append(f"  FreeSIS 변형{variant}: 읽을 행 없음. 응답 앞부분: {txt[:500]!r}")
    if last:
        raise RuntimeError(f"FreeSIS 실패: {last!r}")
    return "", []


def _datago_items(txt):
    d = json.loads(txt)
    r = d.get("response", d)
    code = (r.get("header") or {}).get("resultCode")
    if code not in (None, "00", "0", "INFO-000"):
        raise RuntimeError(f"공공데이터포털 오류 {code}: {(r.get('header') or {}).get('resultMsg')}")
    it = ((r.get("body") or {}).get("items") or {})
    it = it.get("item", []) if isinstance(it, dict) else it
    return it if isinstance(it, list) else [it]


def _to_eok(v):
    """원(또는 백만원) 단위 숫자를 억원으로. 예탁금은 1조~1000조 범위(1e4~1e7억)에 들어오는 단위를 고릅니다."""
    try:
        x = float(str(v).replace(",", ""))
    except (TypeError, ValueError):
        return None
    for div in (1e8, 1e2):  # 원 -> 억원, 백만원 -> 억원
        if 1e4 <= x / div <= 1e7:
            return x / div
    return None


def fetch_deposit_datago(key, days, get_text=None, trace=None):
    """공공데이터포털(금융위원회_금융투자협회종합통계정보)에서 투자자예탁금·신용융자 잔고를 받음. 반환: [(YYYY-MM-DD, 예탁금억원, 신용융자억원|None)]"""
    import urllib.parse
    trace = trace if trace is not None else []
    k = key if "%" in key else urllib.parse.quote(key, safe="")
    bgn = (dt.datetime.now(KST).date() - dt.timedelta(days=days)).strftime("%Y%m%d")
    base = "https://apis.data.go.kr/1160100/service/GetKofiaStatisticsInfoService/"
    def _get(op):
        url = f"{base}{op}?serviceKey={k}&resultType=json&numOfRows=1000&pageNo=1&beginBasDt={bgn}"
        if get_text:
            return get_text(url)
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=40) as r:
                return r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            trace.append(f"  공공데이터 {op}: HTTP {e.code} 본문: {e.read().decode('utf-8', 'replace')[:300]!r}")
            raise
    txt = _get("getSecuritiesMarketTotalCapitalInfo")
    try:
        items = _datago_items(txt)
    except Exception as e:  # noqa: BLE001
        trace.append(f"  공공데이터 증시자금추이 해석 실패({e!r}). 응답 앞부분: {txt[:300]!r}")
        raise
    dep = {}
    for it in items:
        ds = str(it.get("basDt") or "")
        v = _to_eok(it.get("invrDpsgAmt"))
        if len(ds) == 8 and v is not None:
            dep[f"{ds[:4]}-{ds[4:6]}-{ds[6:]}"] = v
    if not dep:
        trace.append(f"  공공데이터 증시자금추이: 읽을 행 없음. 첫 항목: {str(items[:1])[:300]}")
        return []
    cr = {}
    try:
        for it in _datago_items(_get("getGrantingOfCreditBalanceInfo")):
            ds = str(it.get("basDt") or "")
            try:
                x = float(str(it.get("crdTrFingWhl")).replace(",", ""))
            except (TypeError, ValueError):
                continue
            for div in (1e8, 1e2):
                if 1e3 <= x / div <= 1e6:  # 신용융자 1천억~100조원 범위
                    cr[f"{ds[:4]}-{ds[4:6]}-{ds[6:]}"] = x / div
                    break
    except Exception as e:  # noqa: BLE001
        trace.append(f"  신용융자 잔고는 건너뜀: {e!r}")
    return [(d, dep[d], cr.get(d)) for d in sorted(dep)]


def fetch_deposit(out_path, pages=None, pause=0.4, get_bytes=None, post=None):
    """투자자예탁금·신용잔고(억원) 일별 자료를 deposit.json에 저장. 네이버 -> 금융투자협회(FreeSIS) 순서로 시도하고,
    모두 실패하면 받은 내용의 일부를 data/deposit_debug.txt에 남깁니다."""
    def _web(url):  # 일반 브라우저처럼 접속(일부 사이트는 기본 접속 표시를 거절함)
        req = urllib.request.Request(url, headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
            "Referer": "https://finance.naver.com/sise/", "Accept": "text/html,application/xhtml+xml", "Accept-Language": "ko-KR,ko;q=0.9"})
        with urllib.request.urlopen(req, timeout=40) as r:
            return r.read()
    get_bytes = get_bytes or _web
    dbg = os.path.join(os.path.dirname(out_path) or ".", "deposit_debug.txt")
    old = []
    try:
        with open(out_path, encoding="utf-8") as f:
            old = json.load(f).get("rows", [])
    except Exception:  # noqa: BLE001
        pass
    pages = pages or (3 if len(old) >= 200 else 30)
    got = {}
    notes = []
    # 0) 공공데이터포털(권장: GitHub 서버 접속을 막지 않음)
    dkey = os.environ.get("DATAGO_KEY")
    if dkey:
        tr0 = []
        try:
            for d, dep, cr in fetch_deposit_datago(dkey, 540 if len(old) < 200 else 40, trace=tr0):
                got[d] = [d, dep, cr]
            if got:
                log(f"  공공데이터포털에서 예탁금 {len(got)}일 수신")
        except Exception as e:  # noqa: BLE001
            notes.append(f"[공공데이터] 실패: {e!r}")
        for t_ in tr0:
            log(t_)
        notes.extend(tr0)
    else:
        notes.append("[공공데이터] DATAGO_KEY 없음(공공데이터포털 인증키를 GitHub Secrets에 DATAGO_KEY로 등록하면 가장 안정적으로 받습니다)")
    # 1) 네이버
    base = None
    nav_fail = None
    for pg in range(1, (pages if not got else 0) + 1):
        raw = None
        rows = []
        last_err = None
        for b in ([base] if base else ["https://finance.naver.com/sise/sise_deposit.naver", "https://finance.naver.com/sise/sise_deposit.nhn"]):
            try:
                raw = None
                for k in range(2):
                    try:
                        raw = get_bytes(f"{b}?page={pg}")
                        break
                    except Exception as e:  # noqa: BLE001
                        last_err = e
                        log(f"  예탁금(네이버) {pg}페이지 시도 {k + 1} 실패: {e}")
                        time.sleep(0.5 * (k + 1))
                if raw is None:
                    continue
                try:
                    html = raw.decode("euc-kr", "replace")
                except Exception:  # noqa: BLE001
                    html = raw.decode("utf-8", "replace")
                rows = parse_deposit_html(html)
                if rows:
                    base = b
                    break
            except Exception as e:  # noqa: BLE001
                last_err = e
        if not rows:
            if pg == 1:
                nav_fail = (last_err, raw)
            break
        for d, dep, cr in rows:
            got[d] = [d, dep, cr]
        time.sleep(pause)
    # 2) 금융투자협회 FreeSIS
    if not got:
        log("  네이버에서 예탁금 표를 읽지 못해 금융투자협회(FreeSIS)로 시도합니다.")
        notes.append(f"[네이버] 실패. 마지막 오류: {nav_fail[0]!r}" if nav_fail else "[네이버] 실패")
        trace = []
        try:
            txt, rows = _freesis(520 if len(old) < 200 else 30, post, trace)
            for d, dep, cr in rows:
                got[d] = [d, dep, cr]
            if rows:
                log(f"  FreeSIS {len(rows)}일 수신")
        except Exception as e:  # noqa: BLE001
            notes.append(f"[FreeSIS] 실패: {e!r}")
        for t_ in trace:
            log(t_)
        notes.extend(trace)
    if not got:
        raw = nav_fail[1] if nav_fail else None
        _deposit_debug(dbg, "\n".join(notes), raw)
        raise RuntimeError("예탁금 자료를 받지 못했습니다(네이버·FreeSIS 모두 실패). data/deposit_debug.txt 참고.")
    merged = {r[0]: r for r in old}
    for k, v in got.items():
        if v[2] is None and k in merged and merged[k][2] is not None:
            v[2] = merged[k][2]
    merged.update(got)
    rows = [merged[k] for k in sorted(merged)][-400:]
    if len(rows) < 2:
        raise RuntimeError("예탁금 자료가 너무 적습니다.")
    os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
    tmp = out_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"asof": rows[-1][0], "unit": "억원", "rows": rows}, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, out_path)
    try:
        os.remove(dbg)
    except OSError:
        pass
    log(f"deposit.json 저장: {len(rows)}일, 최근 {rows[-1][0]} 예탁금 {rows[-1][1]:,.0f}억원")


# ----------------------------------------------------------------------------
# 텐배거 징후: 후보 선별 → 위험·희석 공시 점검 → 매일 TOP10 기록
#   앱(index.html)의 tenList()와 같은 조건을 씁니다: 고점 대비 -40% 이하, 거래대금(20일/60일) 1.5배 이상,
#   20일 수익 +10% 미만, 20일 평균 거래대금 5억 이상, 부채비율 200% 미만. 점수식도 같습니다.
# ----------------------------------------------------------------------------
TEN_SEVERE = ("관리종목", "상장폐지", "상장적격성", "회생절차", "파산", "횡령", "배임", "주권매매거래정지", "의견거절", "부적정", "감사의견")
TEN_ROUTINE = ("대량보유", "소유상황보고서", "의결권", "주주총회", "기업설명회", "투자설명서", "증권발행실적", "일괄신고", "특수관계인")
TEN_DILUTE = ("유상증자", "전환사채권발행", "신주인수권부사채", "교환사채", "제3자배정", "감자결정", "무상감자", "감자")


def ten_candidates(market_csv, fund_path=None, top=40):
    """market.csv에서 텐배거 징후 후보를 점수순으로 반환: [(code, name, price, score, dd, surge, r20)], 기준일"""
    rows = {}
    last_day = ""
    with open(market_csv, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r.get("시장") == "ETF":
                continue
            d = r["일자"]
            last_day = max(last_day, d)
            o = rows.setdefault(r["종목코드"], {"n": r["종목명"], "d": [], "c": [], "v": [], "fl": 0})
            try:
                o["d"].append(d)
                o["c"].append(float(r["종가"]))
                o["v"].append(float(r["거래량"]))
                if float(r.get("외국인순매수") or 0) or float(r.get("기관순매수") or 0):
                    o["fl"] = 1
            except ValueError:
                o["d"].pop() if len(o["d"]) > len(o["c"]) else None
    dr = {}
    if fund_path and os.path.exists(fund_path):
        try:
            dr = {k: v.get("dr") for k, v in json.load(open(fund_path, encoding="utf-8")).get("stocks", {}).items()}
        except Exception:  # noqa: BLE001
            dr = {}
    out = []
    for code, o in rows.items():
        c, v, d = o["c"], o["v"], o["d"]
        n = len(c)
        if n < 80 or d[-1] != last_day or not o["fl"]:
            continue
        i = n - 1
        t = [c[k] * v[k] for k in range(i - 59, i + 1)]
        t20, t60 = sum(t[-20:]), sum(t)
        if t20 / 20 < 5e8 or t60 <= 0:
            continue
        hi = max(c[max(0, i - 249): i + 1])
        dd, surge, r20 = c[i] / hi - 1, (t20 / 20) / (t60 / 60), c[i] / c[i - 20] - 1
        if not (dd < -0.4 and surge >= 1.5 and r20 < 0.1):
            continue
        x = dr.get(code)
        if x is not None and x >= 200:
            continue
        sc = min(-dd, 0.8) / 0.8 * 50 + min(surge, 3.5) / 3.5 * 40 + (10 if -0.25 <= r20 <= 0.05 else 0)
        out.append((code, o["n"], c[i], sc, dd, surge, r20))
    out.sort(key=lambda x: -x[3])
    return out[:top], last_day


def fetch_ten_news(out_dir, names, asof, http=None, per=3, pause=0.4, hub=None):
    """TOP10 후보의 최근 뉴스(제목·요약)를 data/ten_news.json에 저장. NAVER API HUB 우선, 없으면 Google News."""
    import urllib.parse
    http = http or http_get
    if hub is None:
        cid, sec = os.environ.get("NAVER_HUB_ID"), os.environ.get("NAVER_HUB_SECRET")
        hub = (cid, sec) if cid and sec else None
    res = {}
    for code, name in names:
        try:
            if hub:
                try:
                    r = naver_hub_news(name, hub[0], hub[1], http, per)
                    if r["items"]:
                        res[code] = {"name": name, **r}
                        time.sleep(pause)
                        continue
                except Exception as e:  # noqa: BLE001
                    log(f"  [NAVER 실패→Google] {name}: {type(e).__name__}")
            q = urllib.parse.quote(f'"{name}" when:14d')
            items = parse_news_rss(http(f"https://news.google.com/rss/search?q={q}&hl=ko&gl=KR&ceid=KR:ko"), per)
            res[code] = {"name": name, "items": items, "n7": sum(1 for x in items if x.get("d") and (dt.datetime.now(KST).date() - dt.date.fromisoformat(x["d"])).days <= 7)}
        except Exception as e:  # noqa: BLE001
            log(f"  [뉴스 실패] {name}: {str(e)[:80]}")
        time.sleep(pause)
    if res:
        tmp = os.path.join(out_dir, "ten_news.json.tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"asof": asof, "stocks": res}, f, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp, os.path.join(out_dir, "ten_news.json"))
        log(f"ten_news.json 저장: {len(res)}종목")


http_news = None  # 테스트에서 교체 가능


def fetch_ten(out_dir, key, days=180, top=40, get_bytes=None, get_text=None, pause=0.2):
    """후보에 대해 OpenDART 공시를 점검해 data/ten_flags.json을 만들고, 오늘의 TOP10을 data/ten_log.json에 한 번만 기록."""
    import urllib.parse
    get_bytes = get_bytes or http_bytes
    get_text = get_text or http_get
    cand, last_day = ten_candidates(os.path.join(out_dir, "market.csv"), os.path.join(out_dir, "fundamental.json"), top)
    log(f"  텐배거 후보 {len(cand)}종목(기준일 {last_day})")
    flags, checked = {}, []
    if key and cand:
        by_code, _ = dart_corp_map(key, get_bytes)
        today = dt.datetime.now(KST).date()
        bgn, end = (today - dt.timedelta(days=days)).strftime("%Y%m%d"), today.strftime("%Y%m%d")
        for code, name, *_ in cand:
            cc = by_code.get(code)
            if not cc:
                continue
            q = urllib.parse.urlencode({"crtfc_key": key, "corp_code": cc, "bgn_de": bgn, "end_de": end, "page_count": 100})
            data = json.loads(get_text(f"{DART_API}/list.json?{q}"))
            st = data.get("status")
            if st not in ("000", "013"):
                raise RuntimeError(f"DART 오류 {st}: {data.get('message', '')}")
            checked.append(code)
            sev, dil, ev = [], [], []
            for it in data.get("list", []) if st == "000" else []:
                nm = (it.get("report_nm") or "").strip()
                d = it.get("rcept_dt") or ""
                dd = f"{d[:4]}-{d[4:6]}-{d[6:8]}" if len(d) == 8 else d
                k, lab = dart_kind(nm)
                if len(ev) < 5 and k != "rep" and not any(w in nm for w in TEN_ROUTINE):
                    ev.append([nm[:50], dd, it.get("rcept_no") or "", k, lab])
                if any(w in nm for w in TEN_SEVERE):
                    sev.append([nm[:40], dd])
                elif any(w in nm for w in TEN_DILUTE):
                    dil.append([nm[:40], dd])
            if sev or dil or ev:
                flags[code] = {"sev": sev[:3], "dil": dil[:3], "ev": ev}
            time.sleep(pause)
    asof = f"{last_day[:4]}-{last_day[4:6]}-{last_day[6:]}"
    tmp = os.path.join(out_dir, "ten_flags.json.tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"asof": asof, "days": days, "chk": checked, "stocks": flags}, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, os.path.join(out_dir, "ten_flags.json"))
    # 오늘의 TOP10 기록(중복 기록 방지, 심각 공시가 있는 종목은 제외)
    # 선정 당시의 근거 수치도 함께 남긴다: [코드, 이름, 종가, 고점대비, 거래대금배수, 20일수익, 점수]
    top10 = [[c, n, p, round(dd, 3), round(su, 2), round(r, 3), round(sc, 1)] for c, n, p, sc, dd, su, r in cand if not flags.get(c, {}).get("sev")][:10]
    lp = os.path.join(out_dir, "ten_log.json")
    logd = {"v": 1, "rows": []}
    if os.path.exists(lp):
        try:
            logd = json.load(open(lp, encoding="utf-8"))
        except Exception:  # noqa: BLE001
            pass
    if top10 and not any(r.get("d") == asof for r in logd["rows"]):
        logd["rows"].append({"d": asof, "f": 1 if key else 0, "top": top10})
        logd["rows"] = logd["rows"][-500:]
        tmp = lp + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(logd, f, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp, lp)
        log(f"ten_log.json 기록: {asof} TOP{len(top10)} (누적 {len(logd['rows'])}일)")
    log(f"ten_flags.json 저장: 점검 {len(checked)}종목, 공시 기록 {len(flags)}종목")
    try:
        fetch_ten_news(out_dir, [(c, n) for c, n, *_ in cand if not flags.get(c, {}).get("sev")][:10], asof, http=http_news)
    except Exception as e:  # noqa: BLE001
        log(f"  [텐배거 뉴스 실패] {str(e)[:120]}")


def fetch_events(out_path, key, days=30, max_pages=15, pause=0.2, get_text=None):
    import urllib.parse
    get_text = get_text or http_get
    today = dt.datetime.now(KST).date()
    bgn, end = (today - dt.timedelta(days=min(days, 90))).strftime("%Y%m%d"), today.strftime("%Y%m%d")
    seen, items, scanned = set(), [], 0
    for ty in ("B", "I"):  # B: 주요사항보고, I: 거래소공시(신규시설투자등 자율공시 포함)
        page, total = 1, 1
        while page <= total and page <= max_pages:
            q = urllib.parse.urlencode({"crtfc_key": key, "bgn_de": bgn, "end_de": end, "pblntf_ty": ty, "page_no": page, "page_count": 100})
            data = json.loads(get_text(f"{DART_API}/list.json?{q}"))
            st = data.get("status")
            if st == "013":
                break
            if st != "000":
                raise RuntimeError(f"DART 오류 {st}: {data.get('message', '')}")
            total = int(data.get("total_page") or 1)
            for it in data.get("list", []):
                scanned += 1
                nm = (it.get("report_nm") or "").strip()
                sc = (it.get("stock_code") or "").strip()
                if not sc or not it.get("rcept_no") or it.get("corp_cls") not in ("Y", "K"):
                    continue  # 상장사(유가·코스닥)만
                k, label = event_kind(nm)
                if not k:
                    continue
                key2 = (sc, k)  # 같은 종목·같은 종류는 가장 최근 1건만(정정공시 중복 방지)
                d = it.get("rcept_dt") or ""
                row = {"c": sc, "n": (it.get("corp_name") or "").strip(), "m": "KOSPI" if it.get("corp_cls") == "Y" else "KOSDAQ", "k": k, "l": label, "t": nm,
                       "u": f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={it['rcept_no']}", "d": f"{d[:4]}-{d[4:6]}-{d[6:8]}" if len(d) == 8 else d,
                       "fix": "정정" in nm}
                if key2 in seen:
                    continue
                seen.add(key2)
                items.append(row)
            page += 1
            time.sleep(pause)
    if scanned == 0:
        raise RuntimeError("조회된 공시가 없습니다.")
    items.sort(key=lambda x: x["d"], reverse=True)
    cnt = {}
    for x in items:
        cnt[x["k"]] = cnt.get(x["k"], 0) + 1
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump({"updated": today.isoformat(), "days": days, "items": items}, f, ensure_ascii=False)
    log(f"  공시 {scanned}건 확인 → 자사주 {cnt.get('buyback', 0)} · 시설투자 {cnt.get('capex', 0)} · 지분취득 {cnt.get('stake', 0)}건 저장 ({out_path})")
    return True


def main(argv=None):
    ap = argparse.ArgumentParser(description="운용데스크 데이터 갱신")
    ap.add_argument("--out", default="data")
    ap.add_argument("--days", type=int, default=250, help="가져올 거래일 수 (점수 계산에 최소 70, 가상투자 재생에는 많을수록 좋음)")
    ap.add_argument("--top-kospi", type=int, default=1000)
    ap.add_argument("--top-kosdaq", type=int, default=2000)
    ap.add_argument("--top-etf", type=int, default=300, help="거래대금 상위 ETF 개수(보유·관심 종목은 별도로 포함)")
    ap.add_argument("--min-tv", type=float, default=1.0, help="20일 평균 거래대금(억원)이 이보다 작은 주식은 market.csv에서 뺍니다. 관심종목(watchlist.txt)은 예외. 0이면 끔")
    ap.add_argument("--pause", type=float, default=0.35, help="호출 간 대기(초)")
    ap.add_argument("--skip-market", action="store_true")
    ap.add_argument("--skip-macro", action="store_true")
    ap.add_argument("--skip-news", action="store_true")
    ap.add_argument("--skip-dart", action="store_true")
    ap.add_argument("--skip-val", action="store_true")
    ap.add_argument("--skip-events", action="store_true")
    ap.add_argument("--skip-deposit", action="store_true")
    ap.add_argument("--skip-ten", action="store_true")
    a = ap.parse_args(argv)
    ok = 0
    if not a.skip_market:
        log("== 시장 데이터 ==")
        out = os.path.join(a.out, "market.csv")
        try:
            fetch_market(out, a.days, a.top_kospi, a.top_kosdaq, a.pause)
            ok += 1
            if a.top_etf > 0:
                try:
                    wl = []
                    try:
                        wl = [c for c, _n in read_watchlist(os.path.join(a.out, "watchlist.txt")) if c]
                    except Exception:  # noqa: BLE001
                        pass
                    append_etf(out, top_etf=a.top_etf, keep_codes=wl)
                except Exception as e:  # noqa: BLE001
                    log(f"[ETF 추가 실패] {e}")
        except Exception as e:  # noqa: BLE001
            log(f"[KRX(pykrx) 실패] {e}")
            log("→ 대체 경로(FinanceDataReader, 수급 없이 가격만)로 다시 시도합니다.")
            try:
                fetch_market_fdr(out, a.days, a.top_kospi, a.top_kosdaq, top_etf=a.top_etf)
                ok += 1
            except Exception as e2:  # noqa: BLE001
                log(f"[시장 데이터 실패] {e2}")
        if os.path.exists(out):
            try:
                wl2 = []
                try:
                    wl2 = [c for c, _n in read_watchlist(os.path.join(a.out, "watchlist.txt")) if c]
                except Exception:  # noqa: BLE001
                    pass
                slim_market(out, a.min_tv, keep_codes=wl2)
            except Exception as e:  # noqa: BLE001
                log(f"[파일 줄이기 실패] {e}")
    if not a.skip_macro:
        log("== 매크로 ==")
        try:
            fetch_macro(os.path.join(a.out, "macro.json"), os.environ.get("ECOS_KEY"))
            ok += 1
        except Exception as e:  # noqa: BLE001
            log(f"[매크로 실패] {e}")
    if not a.skip_deposit:
        log("== 투자자예탁금·신용잔고 ==")
        try:
            fetch_deposit(os.path.join(a.out, "deposit.json"))
        except Exception as e:  # noqa: BLE001
            log(f"[예탁금 실패] {e}")
    if not a.skip_news:
        log("== 뉴스 ==")
        try:
            fetch_news(os.path.join(a.out, "news.json"), os.path.join(a.out, "watchlist.txt"))
        except Exception as e:  # noqa: BLE001
            log(f"[뉴스 실패] {e}")
    if not a.skip_dart:
        log("== 공시 ==")
        dkey = os.environ.get("DART_KEY")
        if not dkey:
            log("  DART_KEY가 없어 공시를 건너뜁니다.")
        else:
            try:
                fetch_dart(os.path.join(a.out, "dart.json"), os.path.join(a.out, "watchlist.txt"), dkey)
            except Exception as e:  # noqa: BLE001
                log(f"[공시 실패] {str(e).replace(dkey, '***')}")
        if dkey and not a.skip_events:
            log("== 공시 이벤트(자사주·시설투자·지분취득) ==")
            try:
                fetch_events(os.path.join(a.out, "events.json"), dkey)
            except Exception as e:  # noqa: BLE001
                log(f"[이벤트 실패] {str(e).replace(dkey, '***')}")
        if dkey and not a.skip_val:
            log("== 밸류에이션 ==")
            try:
                fetch_valuation(os.path.join(a.out, "valuation.json"), dkey)
            except Exception as e:  # noqa: BLE001
                log(f"[밸류에이션 실패] {str(e).replace(dkey, '***')}")
            log("== 재무 확장·배당 ==")
            try:
                fetch_fundamental(os.path.join(a.out, "fundamental.json"), dkey)
            except Exception as e:  # noqa: BLE001
                log(f"[재무 확장 실패] {str(e).replace(dkey, '***')}")
    if not a.skip_ten:
        log("== 텐배거 징후 점검·기록 ==")
        try:
            dk = os.environ.get("DART_KEY")
            fetch_ten(a.out, dk)
        except Exception as e:  # noqa: BLE001
            log(f"[텐배거 점검 실패] {str(e).replace(os.environ.get('DART_KEY') or '~', '***')}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
