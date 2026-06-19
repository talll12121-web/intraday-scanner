"""
Momentum Terminal Server
Connects to Interactive Brokers API and serves stock data.

Data sources:
  - reqMktData      : live prices, day range
  - reqHistoricalData: VWAP, SMA20, sparkline (bars)
  - reqHistoricalNews: IB news providers
  - sec-api.io      : insider trading (Form 4, once/day)
  - IB Scanner      : market scanners (gainers, losers, active, etc.)
  - ib.positions()  : account positions
"""

from aiohttp import web
from ib_async import IB, Stock, ScannerSubscription
import asyncio
import math
import os
from datetime import datetime, timedelta
import pytz
import requests
from concurrent.futures import ThreadPoolExecutor
from dotenv import load_dotenv

load_dotenv()

# ── Globals ──
ib = IB()
connected = False

IB_HOST = '127.0.0.1'
IB_PORT = 4001   # IB Gateway: live=4001, paper=4002 | TWS: live=7496, paper=7497
CLIENT_ID = 1

STOCKS = ['AMD', 'META', 'HOOD']

SEC_API_KEY        = os.environ.get('SEC_API_KEY', '')
SEC_API_CALL_LIMIT = 100
SEC_API_COUNTER_FILE = 'sec_api_calls.json'

# Caches
stock_cache     = {}   # symbol -> full data dict (built from ticker + indicator_cache)
indicator_cache = {}   # symbol -> {vwap, sma20, sparkline, dayHigh, dayLow}
news_cache      = {}   # symbol -> [{title, published, source}]
insider_cache   = {}   # symbol -> [{name, relationship, ...}]
scanner_cache   = {}   # scan_code -> {results, updatedAt}

# Live market data subscriptions (reqMktData returns a Ticker updated in real-time)
market_tickers = {}   # symbol -> ib.Ticker
contract_cache = {}   # symbol -> qualified ib.Contract

news_providers = ''   # '+'-separated IB news provider codes, set at startup

executor = ThreadPoolExecutor(max_workers=4)

SCAN_CODES = {
    'TOP_PERC_GAIN':     'Top % Gainers',
    'TOP_PERC_LOSE':     'Top % Losers',
    'MOST_ACTIVE':       'Most Active',
    'HIGH_VS_52W_HL':    '52-Week Highs',
    'LOW_VS_52W_HL':     '52-Week Lows',
    'TOP_OPEN_PERC_GAIN':'Gap Up (Open)',
    'TOP_OPEN_PERC_LOSE':'Gap Down (Open)',
    'HOT_BY_VOLUME':     'Hot by Volume',
}


# ── Helpers ──

def safe_val(v, digits=2):
    """Return rounded float or None — treats NaN/inf as None."""
    if v is None:
        return None
    try:
        f = float(v)
        if math.isnan(f) or math.isinf(f):
            return None
        return round(f, digits) if digits > 0 else int(f)
    except Exception:
        return None


def is_market_open():
    et = pytz.timezone('America/New_York')
    now = datetime.now(et)
    if now.weekday() >= 5:
        return False
    mins = now.hour * 60 + now.minute
    return 570 <= mins < 960


def calculate_vwap(bars):
    if not bars:
        return None
    vol = sum(b.volume for b in bars)
    if not vol:
        return None
    return sum((b.high + b.low + b.close) / 3 * b.volume for b in bars) / vol


def calculate_sma(bars, period=20):
    if not bars:
        return None
    use = bars[-period:]
    return sum(b.close for b in use) / len(use)


# ── Connection ──

async def connect_to_ib():
    global connected
    try:
        if not ib.isConnected():
            await ib.connectAsync(IB_HOST, IB_PORT, clientId=CLIENT_ID)
            connected = True
            print(f"[OK] Connected to IB Gateway on port {IB_PORT}")
            return True
    except Exception as e:
        print(f"[X] Failed to connect: {e}")
        connected = False
        return False
    return connected


# ── Contract ──

async def get_contract(symbol):
    if symbol in contract_cache:
        return contract_cache[symbol]
    contract = Stock(symbol, 'SMART', 'USD')
    await ib.qualifyContractsAsync(contract)
    contract_cache[symbol] = contract
    return contract


# ── Live Market Data ──

async def subscribe_ticker(symbol):
    """Request a real-time snapshot for a symbol using reqTickersAsync.

    reqTickersAsync fetches a single snapshot and returns when data arrives.
    Covered by the US Securities Snapshot bundle — no streaming subscription needed.
    """
    contract = await get_contract(symbol)
    tickers = await ib.reqTickersAsync(contract)
    ticker = tickers[0] if tickers else None
    if ticker:
        market_tickers[symbol] = ticker
    return ticker


def unsubscribe_ticker(symbol):
    """Remove symbol from snapshot pool (snapshots are one-shot, nothing to cancel)."""
    market_tickers.pop(symbol, None)


def build_stock_data(symbol):
    """Build the stock dict from live ticker + cached indicators. Synchronous."""
    ticker = market_tickers.get(symbol)
    ind = indicator_cache.get(symbol, {})

    # Price: last trade → bid/ask midpoint → cached
    price = safe_val(ticker.last) if ticker else None
    if price is None and ticker:
        bid_v = safe_val(ticker.bid)
        ask_v = safe_val(ticker.ask)
        if bid_v and ask_v:
            price = round((bid_v + ask_v) / 2, 2)
    if price is None:
        return stock_cache.get(symbol)

    prev_close = safe_val(ticker.close) if ticker else None
    change     = round(price - prev_close, 2) if prev_close else None
    change_pct = round((price - prev_close) / prev_close * 100, 2) if prev_close else None

    # Day range: live ticker first, fall back to bar-based cache
    day_high = safe_val(ticker.high) if ticker else None
    day_low  = safe_val(ticker.low)  if ticker else None
    if day_high is None:
        day_high = ind.get('dayHigh')
    if day_low is None:
        day_low = ind.get('dayLow')

    vwap      = ind.get('vwap')
    sma20     = ind.get('sma20')
    sparkline = ind.get('sparkline', [])

    is_positive = bool(vwap and sma20 and price > vwap and price > sma20)

    result = {
        'ticker':    symbol,
        'price':     price,
        'prevClose': prev_close,
        'change':    change,
        'changePct': change_pct,
        'dayHigh':   day_high,
        'dayLow':    day_low,
        'vwap':      vwap,
        'sma20':     sma20,
        'sparkline': sparkline,
        'isPositive': is_positive,
        'timestamp': datetime.now().isoformat(),
        'marketOpen': is_market_open(),
    }
    stock_cache[symbol] = result
    return result


# ── Indicators (bars) ──

async def refresh_indicators(symbol):
    """Fetch historical bars to calculate VWAP, SMA20, sparkline, day range."""
    contract = await get_contract(symbol)
    market_open = is_market_open()

    bars_1min  = []
    bars_daily = []

    try:
        if market_open:
            bars_1min = await ib.reqHistoricalDataAsync(
                contract, endDateTime='', durationStr='1 D',
                barSizeSetting='1 min', whatToShow='TRADES',
                useRTH=True, formatDate=1, timeout=15
            ) or []
            await asyncio.sleep(0.3)

        bars_daily = await ib.reqHistoricalDataAsync(
            contract, endDateTime='', durationStr='1 M',
            barSizeSetting='1 day', whatToShow='TRADES',
            useRTH=True, formatDate=1, timeout=15
        ) or []

    except Exception as e:
        print(f"[IND] {symbol}: {e}")
        return

    vwap = calculate_vwap(bars_1min) if bars_1min else (
        (bars_daily[-1].high + bars_daily[-1].low + bars_daily[-1].close) / 3
        if bars_daily else None
    )
    sma20     = calculate_sma(bars_daily, 20) if bars_daily else None
    sparkline = [round(b.close, 2) for b in bars_daily[-20:]] if bars_daily else []

    if bars_1min:
        day_high = round(max(b.high for b in bars_1min), 2)
        day_low  = round(min(b.low  for b in bars_1min), 2)
    elif bars_daily:
        day_high = round(bars_daily[-1].high, 2)
        day_low  = round(bars_daily[-1].low,  2)
    else:
        day_high = day_low = None

    indicator_cache[symbol] = {
        'vwap':     round(vwap,  2) if vwap  else None,
        'sma20':    round(sma20, 2) if sma20 else None,
        'sparkline': sparkline,
        'dayHigh':  day_high,
        'dayLow':   day_low,
    }
    print(f"[IND] {symbol}: VWAP={indicator_cache[symbol]['vwap']} SMA20={indicator_cache[symbol]['sma20']}")


# ── IB News ──

async def init_news_providers():
    """Query IB for available news providers and build the provider code string."""
    global news_providers
    try:
        providers = await ib.reqNewsProvidersAsync()
        if providers:
            news_providers = '+'.join(p.code for p in providers)
            print(f"[NEWS] Providers: {news_providers}")
        else:
            print("[NEWS] No news providers available (check your IB subscription)")
    except Exception as e:
        print(f"[NEWS] Could not fetch providers: {e}")


async def fetch_news_ib(symbol):
    """Fetch recent headlines for a symbol from IB news providers."""
    if not news_providers:
        return []
    try:
        contract = await get_contract(symbol)
        if not contract.conId:
            return []
        headlines = await ib.reqHistoricalNewsAsync(
            conId=contract.conId,
            providerCodes=news_providers,
            startDateTime='',
            endDateTime='',
            totalResults=10,
        )
        import re
        _prefix = re.compile(r'^\{[^}]*\}\s*')
        return [
            {
                'title':     _prefix.sub('', h.headline),
                'link':      '',           # IB news has no public URL
                'published': str(h.time),
                'source':    h.providerCode,
            }
            for h in headlines
        ]
    except Exception as e:
        print(f"[IB NEWS] {symbol}: {e}")
        return []


# ── Insider Trading (sec-api.io Form 4) ──

TRANSACTION_CODES = {
    'P': 'Purchase', 'S': 'Sale', 'A': 'Award', 'D': 'Disposition',
    'F': 'Tax Withholding', 'G': 'Gift', 'M': 'Option Exercise',
    'X': 'Option Exercise', 'C': 'Conversion', 'W': 'Will/Inheritance',
}

def _load_api_counter():
    import json, os
    try:
        if os.path.exists(SEC_API_COUNTER_FILE):
            return json.load(open(SEC_API_COUNTER_FILE))['calls_used']
    except Exception:
        pass
    return 0

def _save_api_counter(n):
    import json
    try:
        json.dump({'calls_used': n}, open(SEC_API_COUNTER_FILE, 'w'))
    except Exception:
        pass

api_calls_used = _load_api_counter()

def _fetch_insiders_batch(symbols):
    """Fetch insider trades for ALL watched symbols in a single API call."""
    global api_calls_used
    if not SEC_API_KEY or SEC_API_KEY == 'YOUR_API_KEY_HERE':
        print("[INSIDER] No SEC_API_KEY configured")
        return {}
    if api_calls_used >= SEC_API_CALL_LIMIT:
        print(f"[INSIDER] API call limit reached ({SEC_API_CALL_LIMIT})")
        return {}
    try:
        today    = datetime.now().strftime('%Y-%m-%d')
        tickers  = ' OR '.join(symbols)
        payload  = {
            'query': f'issuer.tradingSymbol:({tickers}) AND periodOfReport:[2025-01-01 TO {today}]',
            'from': '0',
            'size': '50',
            'sort': [{'filedAt': {'order': 'desc'}}],
        }
        resp = requests.post(
            'https://api.sec-api.io/insider-trading',
            json=payload,
            headers={'Authorization': SEC_API_KEY},
            timeout=15,
        )
        api_calls_used += 1
        _save_api_counter(api_calls_used)
        print(f"[INSIDER] API call #{api_calls_used}/{SEC_API_CALL_LIMIT}")
        if resp.status_code != 200:
            print(f"[INSIDER] HTTP {resp.status_code} — {resp.text[:120]}")
            return {}

        filings = resp.json().get('transactions', [])
        result  = {s: [] for s in symbols}

        for filing in filings:
            sym = filing.get('issuer', {}).get('tradingSymbol', '')
            if sym not in result:
                continue
            owner = filing.get('reportingOwner', {})
            rel   = owner.get('relationship', {})
            name  = owner.get('name', '')
            roles = []
            if rel.get('isDirector'):        roles.append('Director')
            if rel.get('isOfficer'):         roles.append(rel.get('officerTitle') or 'Officer')
            if rel.get('isTenPercentOwner'): roles.append('10% Owner')
            relationship = ', '.join(roles) or 'Other'

            for tx in filing.get('nonDerivativeTable', {}).get('transactions', []):
                code   = tx.get('coding', {}).get('code', '')
                amt    = tx.get('amounts', {})
                shares = amt.get('shares', '')
                price  = amt.get('pricePerShare', '')
                value  = round(float(shares) * float(price), 2) if shares and price else ''
                date   = tx.get('transactionDate') or filing.get('periodOfReport', '')
                result[sym].append({
                    'name':         name,
                    'relationship': relationship,
                    'date':         date,
                    'transaction':  TRANSACTION_CODES.get(code, code),
                    'cost':         f'${price:.2f}' if price else '',
                    'shares':       f'{int(shares):,}' if shares else '',
                    'value':        f'${value:,.0f}' if value else '',
                    'ticker':       sym,
                })

        for sym, txs in result.items():
            print(f"  {sym}: {len(txs)} transactions")
        return result
    except Exception as e:
        print(f"[INSIDER] Batch fetch error: {e}")
        return {}


# ── Background Loops ──

async def fetch_all_snapshots():
    """Request one snapshot per symbol. Uses frozen data type when market is closed."""
    ib.reqMarketDataType(1 if is_market_open() else 2)  # 1=live, 2=frozen last price
    for symbol in list(STOCKS):
        try:
            await subscribe_ticker(symbol)
            build_stock_data(symbol)
            await asyncio.sleep(0.3)
        except Exception as e:
            print(f"  [PRICE] {symbol}: {e}")
    summary = '  '.join(
        f"{s}: ${stock_cache[s]['price']}" for s in STOCKS if s in stock_cache
    )
    print(f"[PRICE] {summary}")


async def refresh_prices_loop():
    """Refresh prices every 5s during market hours. When closed, fetch once and wait."""
    last_market_state = None
    while True:
        if not connected:
            await asyncio.sleep(5)
            continue
        open_now = is_market_open()
        if open_now:
            await fetch_all_snapshots()
            last_market_state = 'open'
            await asyncio.sleep(5)
        else:
            # Fetch once when market first closes (or on startup), then sleep until open
            if last_market_state != 'closed':
                print("[PRICE] Market closed — fetching frozen prices once.")
                await fetch_all_snapshots()
                last_market_state = 'closed'
            await asyncio.sleep(60)  # check every minute if market has opened


async def refresh_indicators_loop():
    """Fetches historical bars for VWAP/SMA20/sparkline every 5 min (market) / 1 hr (closed)."""
    await asyncio.sleep(15)  # Let subscriptions warm up; stagger from IV loop
    while True:
        if not connected:
            await asyncio.sleep(10)
            continue
        print(f"\n[IND] Refreshing indicators for {len(STOCKS)} stocks...")
        for symbol in list(STOCKS):
            try:
                await refresh_indicators(symbol)
                await asyncio.sleep(3)  # avoid HMDS pacing violations
            except Exception as e:
                print(f"  {symbol}: IND ERROR - {e}")
        interval = 300 if is_market_open() else 3600
        print(f"[IND] Done. Next in {interval // 60}m")
        await asyncio.sleep(interval)



async def refresh_news_loop():
    """Fetches IB news headlines every 5 minutes."""
    await asyncio.sleep(15)
    await init_news_providers()
    while True:
        if not connected:
            await asyncio.sleep(10)
            continue
        print(f"\n[NEWS] Fetching news for {len(STOCKS)} stocks...")
        for symbol in list(STOCKS):
            try:
                articles = await fetch_news_ib(symbol)
                news_cache[symbol] = articles
                print(f"  {symbol}: {len(articles)} articles")
                await asyncio.sleep(1)
            except Exception as e:
                print(f"  {symbol}: NEWS ERROR - {e}")
        print("[NEWS] Done. Next in 5m")
        await asyncio.sleep(300)


async def fetch_insiders_manual(request):
    """Manually triggered insider data fetch — uses 1 API call."""
    if not connected:
        return web.json_response({'error': 'Not connected'}, status=500)
    if api_calls_used >= SEC_API_CALL_LIMIT:
        return web.json_response({'error': f'API call limit reached ({SEC_API_CALL_LIMIT})'}, status=429)
    symbols = list(STOCKS)
    print(f"\n[INSIDER] Manual fetch for {symbols} (call #{api_calls_used + 1}/{SEC_API_CALL_LIMIT})...")
    loop = asyncio.get_event_loop()
    try:
        data = await loop.run_in_executor(executor, _fetch_insiders_batch, symbols)
        insider_cache.update(data)
    except Exception as e:
        print(f"[INSIDER] Fetch error: {e}")
        return web.json_response({'error': str(e)}, status=500)
    return web.json_response({
        'data':       insider_cache,
        'callsUsed':  api_calls_used,
        'callsLimit': SEC_API_CALL_LIMIT,
    })


async def keep_alive():
    while True:
        try:
            if not ib.isConnected():
                print("[!] Connection lost — reconnecting...")
                await connect_to_ib()
                if connected:
                    pass  # refresh_prices_loop will re-snapshot on next tick
            await asyncio.sleep(60)
        except Exception as e:
            print(f"[!] Keep-alive error: {e}")
            await asyncio.sleep(60)


async def cleanup_stale_caches():
    """Every 10 minutes, prune cache entries for symbols no longer in STOCKS."""
    while True:
        await asyncio.sleep(600)
        current = set(STOCKS)
        stale = set()
        for cache in [stock_cache, indicator_cache, news_cache, insider_cache, market_tickers, contract_cache]:
            for k in list(cache):
                if k not in current:
                    cache.pop(k, None)
                    stale.add(k)
        if stale:
            print(f"[CACHE] Pruned stale entries: {sorted(stale)}")


# ── HTTP Endpoints ──

async def get_status(request):
    return web.json_response({'connected': connected, 'port': IB_PORT, 'stocks': STOCKS})


async def get_all_stocks(request):
    if not connected:
        return web.json_response({'error': 'Not connected'}, status=500)
    results = [stock_cache.get(s, {'ticker': s, 'error': 'Loading...'}) for s in STOCKS]
    return web.json_response(results)


async def get_stock(request):
    symbol = request.match_info['symbol'].upper()
    if symbol in stock_cache:
        return web.json_response(stock_cache[symbol])
    return web.json_response({'error': f'No data for {symbol}'}, status=404)


async def force_refresh(request):
    """Re-read from live tickers (data is already streaming, this just rebuilds the cache)."""
    if not connected:
        return web.json_response({'error': 'Not connected'}, status=500)
    results = []
    for symbol in list(STOCKS):
        data = build_stock_data(symbol)
        results.append(data if data else {'ticker': symbol, 'error': 'No data'})
    return web.json_response(results)


async def get_all_news(request):
    return web.json_response(news_cache)


async def get_news(request):
    symbol = request.match_info['symbol'].upper()
    return web.json_response(news_cache.get(symbol, []))


async def get_all_insiders(request):
    return web.json_response({
        'data':       insider_cache,
        'callsUsed':  api_calls_used,
        'callsLimit': SEC_API_CALL_LIMIT,
    })


async def get_insiders(request):
    symbol = request.match_info['symbol'].upper()
    return web.json_response(insider_cache.get(symbol, []))


async def get_positions(request):
    """Return current account positions with unrealized P&L from cached prices."""
    try:
        positions = ib.positions()
        result = []
        for p in positions:
            symbol = p.contract.symbol
            cached = stock_cache.get(symbol, {})
            price  = cached.get('price')
            unreal = round((price - p.avgCost) * p.position, 2) if price and p.position else None
            pct    = round((price - p.avgCost) / p.avgCost * 100, 2) if price and p.avgCost else None
            result.append({
                'symbol':        symbol,
                'position':      p.position,
                'avgCost':       round(p.avgCost, 2),
                'currentPrice':  price,
                'unrealizedPnL': unreal,
                'unrealizedPct': pct,
                'account':       p.account,
            })
        return web.json_response(result)
    except Exception as e:
        return web.json_response({'error': str(e)}, status=500)


async def get_scanner(request):
    """Run an IB market scanner. Uses a 3-minute cache to avoid hammering the API."""
    scan_code = request.query.get('code', 'TOP_PERC_GAIN')
    if scan_code not in SCAN_CODES:
        return web.json_response({'error': 'Invalid scan code'}, status=400)

    cached = scanner_cache.get(scan_code)
    if cached and (datetime.now() - cached['updatedAt']).seconds < 180:
        return web.json_response(cached['results'])

    if not connected:
        return web.json_response({'error': 'Not connected'}, status=500)

    try:
        sub = ScannerSubscription(
            instrument='STK',
            locationCode='STK.US.MAJOR',
            scanCode=scan_code,
            numberOfRows=20,
        )
        results = await ib.reqScannerDataAsync(sub)
        data = []
        for r in results:
            try:
                contract = r.contractDetails.contract if r.contractDetails else None
                symbol   = contract.symbol if contract else ''
                # primaryExch may not be present on all scanner result contracts
                exch = (getattr(contract, 'primaryExch', '') or
                        getattr(contract, 'exchange', '')) if contract else ''
                if symbol:
                    sd = stock_cache.get(symbol, {})
                    # r.distance holds the scan metric (e.g. % change for gain/loss scans)
                    distance = None
                    try:
                        distance = float(r.distance) if r.distance else None
                    except (ValueError, TypeError):
                        pass
                    data.append({
                        'rank':      r.rank + 1,
                        'symbol':    symbol,
                        'exchange':  exch,
                        'price':     sd.get('price'),
                        'changePct': sd.get('changePct') if sd.get('changePct') is not None else distance,
                    })
            except Exception as re:
                print(f"[SCANNER] row parse error: {re}")
        scanner_cache[scan_code] = {'results': data, 'updatedAt': datetime.now()}
        return web.json_response(data)
    except Exception as e:
        # Error 162 ("scanner subscription cancelled") fires after results arrive — benign.
        # Return cached results if we have them; otherwise surface the error.
        if '162' in str(e) or 'cancelled' in str(e).lower():
            cached = scanner_cache.get(scan_code)
            if cached:
                return web.json_response(cached['results'])
        print(f"[SCANNER] {scan_code}: {e}")
        return web.json_response({'error': str(e)}, status=500)


async def get_scan_codes(request):
    return web.json_response(SCAN_CODES)


async def add_ticker(request):
    data = await request.json()
    symbol = data.get('symbol', '').upper().strip()
    if not symbol:
        return web.json_response({'error': 'No symbol provided'}, status=400)
    if symbol in STOCKS:
        return web.json_response({'error': f'{symbol} already in list'}, status=400)
    STOCKS.append(symbol)
    asyncio.create_task(subscribe_ticker(symbol))
    asyncio.create_task(refresh_indicators(symbol))
    asyncio.create_task(_add_news(symbol))
    return web.json_response({'stocks': STOCKS})


async def _add_news(symbol):
    articles = await fetch_news_ib(symbol)
    news_cache[symbol] = articles


async def remove_ticker(request):
    data = await request.json()
    symbol = data.get('symbol', '').upper().strip()
    if not symbol:
        return web.json_response({'error': 'No symbol provided'}, status=400)
    if symbol not in STOCKS:
        return web.json_response({'error': f'{symbol} not in list'}, status=400)
    STOCKS.remove(symbol)
    unsubscribe_ticker(symbol)
    for cache in [stock_cache, indicator_cache, news_cache, insider_cache, contract_cache]:
        cache.pop(symbol, None)
    return web.json_response({'stocks': STOCKS})


async def serve_ui(request):
    return web.FileResponse('ibkr_screener.html')


# ── Startup ──

async def start_app():
    print("=" * 60)
    print("Momentum Terminal")
    print("=" * 60)

    if not await connect_to_ib():
        print(f"\n[!] Could not connect to IB Gateway on port {IB_PORT}")
        print("[!] Starting web server anyway — will retry IB connection in background\n")

    asyncio.create_task(keep_alive())
    asyncio.create_task(refresh_prices_loop())
    asyncio.create_task(refresh_indicators_loop())
    asyncio.create_task(refresh_news_loop())
    asyncio.create_task(cleanup_stale_caches())

    app = web.Application()
    import aiohttp_cors
    cors = aiohttp_cors.setup(app, defaults={
        "*": aiohttp_cors.ResourceOptions(
            allow_credentials=True, expose_headers="*", allow_headers="*"
        )
    })

    cors.add(app.router.add_get('/api/status',            get_status))
    cors.add(app.router.add_get('/api/stocks',            get_all_stocks))
    cors.add(app.router.add_get('/api/stock/{symbol}',    get_stock))
    cors.add(app.router.add_post('/api/refresh',          force_refresh))
    cors.add(app.router.add_get('/api/news',              get_all_news))
    cors.add(app.router.add_get('/api/news/{symbol}',     get_news))
    cors.add(app.router.add_get('/api/insiders',           get_all_insiders))
    cors.add(app.router.add_get('/api/insiders/{symbol}',  get_insiders))
    cors.add(app.router.add_post('/api/insiders/fetch',    fetch_insiders_manual))
    cors.add(app.router.add_get('/api/positions',         get_positions))
    cors.add(app.router.add_get('/api/scanner',           get_scanner))
    cors.add(app.router.add_get('/api/scan-codes',        get_scan_codes))
    cors.add(app.router.add_post('/api/ticker/add',       add_ticker))
    cors.add(app.router.add_post('/api/ticker/remove',    remove_ticker))
    cors.add(app.router.add_get('/',                      serve_ui))

    print(f"\n[OK] Server ready at http://localhost:5000")
    print("Press Ctrl+C to stop\n")

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, '0.0.0.0', 5000)
    await site.start()

    while True:
        await asyncio.sleep(1)


if __name__ == '__main__':
    try:
        asyncio.run(start_app())
    except KeyboardInterrupt:
        print("\nShutting down...")
