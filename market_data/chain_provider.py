"""
Option Chain Provider - CLIENT
This module now acts as a client to the dedicated Market Data Microservice.
It fetches data via HTTP requests.
"""
from typing import Dict, Optional, List
from utils.logger import logger
from models.state import state  # Keep state for local caching
from . import data_client       # Import the module to avoid circular dependency issues
import config


# Symbol configurations (only gap is hardcoded, rest is dynamic)
SYMBOL_CONFIG: Dict[str, Dict] = {
    'NIFTY': {
        'segment': 2,            # NSE F&O
        'cash_index_segment': 1, # NSECM
        'gap': 50,
        'min_roll_threshold': 30,
        'max_order_qty': 1800,
        'min_future_price': 10000
    },
    'BANKNIFTY': {
        'segment': 2,
        'cash_index_segment': 1,
        'gap': 100,
        'min_roll_threshold': 60,
        'max_order_qty': 900,
        'min_future_price': 20000
    },
    'FINNIFTY': {
        'segment': 2,
        'cash_index_segment': 1,
        'gap': 50,
        'min_roll_threshold': 30,
        'max_order_qty': 1800,
        'min_future_price': 10000
    },
    'MIDCPNIFTY': {
        'segment': 2,
        'cash_index_segment': 1,
        'gap': 25,
        'min_roll_threshold': 20,
        'max_order_qty': 4200,
        'min_future_price': 5000
    },
    'SENSEX': {
        'segment': 12,            # BSE F&O
        'cash_index_segment': 11, # BSECM
        'gap': 100,
        'min_roll_threshold': 65,
        'max_order_qty': 5000,
        'min_future_price': 50000
    },
    'BANKEX': {
        'segment': 12,
        'cash_index_segment': 11,
        'gap': 100,
        'min_roll_threshold': 60,
        'max_order_qty': 4000,
        'min_future_price': 20000
    },
}


async def get_ltp(token: int, exchange_segment: int = config.EXCHANGE_NSEFO, ignore_cache: bool = False) -> float:
    """Get LTP from the main application's synchronized price cache."""
    try:
        token = int(token)
        if not ignore_cache:
            cached = state.get_price(token)
            if cached is not None and cached > 0:
                return cached

        logger.debug(f"💰 LTP for {token} not found in local cache, fetching from microservice...")
        return await data_client.get_ltp_from_service(token, exchange_segment)

    except Exception as e:
        logger.error(f"Get LTP error for token {token}: {e}")
        return 0.0


async def get_market_depth(token: int, exchange_segment: int = config.EXCHANGE_NSEFO) -> Optional[Dict]:
    """Fetches market depth for a given token from the Market Data Microservice."""
    return await data_client.get_market_depth_from_service(token)


async def get_bulk_market_depth(instruments: List[Dict]) -> Dict[int, Dict]:
    """Fetches market depth for multiple tokens from the Market Data Microservice."""
    return await data_client.get_bulk_market_depth_from_service(instruments)


async def get_bulk_ltp(tokens: List[int], exchange_segment: int) -> Dict[int, float]:
    """Fetches LTPs for multiple tokens from the Market Data Microservice."""
    return await data_client.get_bulk_ltp_from_service(tokens)


def _spot_details_from_chain(cached_chain: Dict) -> Dict:
    """
    Build a spot_details dict from a cached chain.
    Centralised here so both the fresh-cache path and the stale-fallback
    path return exactly the same keys — including cash_segment.
    """
    sym = cached_chain.get("symbol", "")
    sym_cfg = SYMBOL_CONFIG.get(sym, {})
    return {
        "fut_ltp":          cached_chain.get("fut_ltp"),
        "atm":              cached_chain.get("atm"),
        "lot_size":         cached_chain.get("lot_size"),
        "expiry_date":      cached_chain.get("expiry"),
        "dte":              cached_chain.get("dte"),
        "exchange_segment": cached_chain.get("exchange_segment"),
        "base_symbol":      sym,
        "fut_token":        cached_chain.get("fut_token"),
        # ✅ pass cash_segment through — needed by _build_new_chain on server
        "cash_segment":     cached_chain.get("cash_segment") or sym_cfg.get("cash_index_segment"),
        "gap":              sym_cfg.get("gap"),
    }


async def get_spot_details(symbol: str, target_expiry: str = None, use_cache_only: bool = False) -> Optional[Dict]:
    """
    Fetches spot details. It first tries to derive them from the local option chain cache.
    If that fails, it calls the Market Data Service as a fallback.
    """
    symbol_upper = symbol.upper()
    try:
        # 1. Try to get details from the local option chain cache first.
        cached_chain = state.get_option_chain(symbol_upper)
        if cached_chain and not state.is_option_chain_stale(symbol_upper, max_age=15):
            spot_details = _spot_details_from_chain(cached_chain)
            if all(v is not None for v in spot_details.values()):
                logger.debug(f"Serving spot details for {symbol_upper} from local cache.")
                return spot_details

        # 2. If local cache is insufficient, fetch from the microservice.
        logger.debug(f"Local cache insufficient for spot details for {symbol_upper}. Fetching from service...")
        spot_data = await data_client.get_spot_details_from_service(symbol)
        if spot_data:
            fut_ltp   = spot_data.get('fut_ltp', 0)
            min_price = SYMBOL_CONFIG.get(symbol_upper, {}).get('min_future_price', 0)
            if min_price > 0 and fut_ltp < min_price:
                logger.warning(f"⚠️ Discarding invalid spot details for {symbol_upper}: LTP {fut_ltp} < {min_price}")
                return None
            return spot_data

        # 3. Last resort — stale cached chain.
        if cached_chain:
            logger.warning(f"Falling back to stale cached spot details for {symbol_upper}.")
            return _spot_details_from_chain(cached_chain)

        return None

    except Exception as e:
        logger.error(f"❌ Error in async get_spot_details client: {e}", exc_info=True)
        return None


async def get_option_chain(symbol: str, strike_range: int = 5, target_expiry: str = None) -> Optional[Dict]:
    """
    Fetches the option chain. It prioritizes the local cache, which is kept warm
    by a background sync task. It only fetches directly from the microservice as a fallback.
    """
    symbol_upper = symbol.upper()
    try:
        # For rolls, force a fresh build from the service.
        if target_expiry:
            logger.info(f"Forcing fresh chain fetch for {symbol_upper} due to target_expiry: {target_expiry}")
            chain_data = await data_client.get_option_chain_from_service(symbol)
            if chain_data:
                state.update_option_chain(symbol_upper, chain_data)
            return chain_data

        # 1. Check local cache first.
        cached_chain = state.get_option_chain(symbol_upper)
        if cached_chain and not state.is_option_chain_stale(symbol_upper, max_age=15):
            logger.debug(f"Serving option chain for {symbol_upper} from local cache.")
            return cached_chain

        # 2. Cache is stale or empty — fetch from microservice.
        logger.debug(f"Local cache for {symbol_upper} is stale or empty. Fetching from Market Data Microservice...")
        chain_data = await data_client.get_option_chain_from_service(symbol)
        if chain_data:
            fut_ltp   = chain_data.get('fut_ltp', 0)
            min_price = SYMBOL_CONFIG.get(symbol_upper, {}).get('min_future_price', 0)
            if min_price > 0 and fut_ltp < min_price:
                logger.warning(f"⚠️ Discarding invalid option chain for {symbol_upper}: Spot {fut_ltp} < {min_price}")
                return None  # Do not update cache
            state.update_option_chain(symbol_upper, chain_data)
            logger.debug(f"Successfully updated local option chain cache for {symbol}.")

        # Fall back to stale cache if fetch failed.
        return chain_data or cached_chain

    except Exception as e:
        logger.error(f"❌ Error in get_option_chain client: {e}", exc_info=True)
        return None
