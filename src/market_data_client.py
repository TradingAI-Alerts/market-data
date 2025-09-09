import asyncio
import aiohttp
import websockets
import json
import os
from datetime import datetime, timedelta
from typing import Dict, List, Optional
import asyncpg

class AlpacaDataClient:
    """Real-time market data from Alpaca (free tier available)"""
    
    def __init__(self, api_key: str, secret_key: str, base_url: str = "https://paper-api.alpaca.markets"):
        self.api_key = api_key
        self.secret_key = secret_key
        self.base_url = base_url
        self.ws_url = "wss://stream.data.alpaca.markets/v2/iex"
        self.session = None
        
    async def initialize(self):
        """Initialize HTTP session"""
        self.session = aiohttp.ClientSession(
            headers={
                'APCA-API-KEY-ID': self.api_key,
                'APCA-API-SECRET-KEY': self.secret_key
            }
        )
    
    async def get_historical_bars(self, symbol: str, days: int = 30) -> List[Dict]:
        """Get historical 1-minute bars"""
        end_date = datetime.now()
        start_date = end_date - timedelta(days=days)
        
        # Use data API endpoint instead of paper trading endpoint
        data_url = "https://data.alpaca.markets"
        url = f"{data_url}/v2/stocks/{symbol}/bars"
        params = {
            'start': start_date.isoformat(),
            'end': end_date.isoformat(),
            'timeframe': '1Min',
            'limit': 10000
        }
        
        async with self.session.get(url, params=params) as response:
            data = await response.json()
            
            bars = []
            for bar in data.get('bars', []):
                bars.append({
                    'symbol': symbol,
                    'ts': datetime.fromisoformat(bar['t'].replace('Z', '+00:00')),
                    'open': float(bar['o']),
                    'high': float(bar['h']),
                    'low': float(bar['l']),
                    'close': float(bar['c']),
                    'volume': int(bar['v'])
                })
            
            return bars
    
    async def stream_live_data(self, symbols: List[str], callback):
        """Stream live market data via WebSocket"""
        
        async with websockets.connect(self.ws_url) as websocket:
            # Authenticate
            auth_msg = {
                "action": "auth",
                "key": self.api_key,
                "secret": self.secret_key
            }
            await websocket.send(json.dumps(auth_msg))
            
            # Subscribe to bars
            subscribe_msg = {
                "action": "subscribe",
                "bars": symbols
            }
            await websocket.send(json.dumps(subscribe_msg))
            
            print(f"🔴 Streaming live data for: {', '.join(symbols)}")
            
            async for message in websocket:
                try:
                    data = json.loads(message)
                    
                    for bar_data in data.get('bars', []):
                        bar = {
                            'symbol': bar_data['S'],
                            'ts': datetime.fromisoformat(bar_data['t'].replace('Z', '+00:00')),
                            'open': float(bar_data['o']),
                            'high': float(bar_data['h']),
                            'low': float(bar_data['l']),
                            'close': float(bar_data['c']),
                            'volume': int(bar_data['v'])
                        }
                        
                        await callback(bar)
                        
                except Exception as e:
                    print(f"❌ WebSocket error: {e}")

class IEXDataClient:
    """Alternative free market data from IEX Cloud"""
    
    def __init__(self, token: str):
        self.token = token
        self.base_url = "https://cloud.iexapis.com/stable"
        self.session = None
    
    async def initialize(self):
        self.session = aiohttp.ClientSession()
    
    async def get_historical_bars(self, symbol: str, days: int = 30) -> List[Dict]:
        """Get historical intraday data"""
        
        url = f"{self.base_url}/stock/{symbol}/intraday-prices"
        params = {
            'token': self.token,
            'chartLast': days
        }
        
        async with self.session.get(url, params=params) as response:
            data = await response.json()
            
            bars = []
            for bar in data:
                if bar['close'] is not None:
                    bars.append({
                        'symbol': symbol,
                        'ts': datetime.fromisoformat(f"{bar['date']}T{bar['minute']}:00"),
                        'open': float(bar['open'] or bar['close']),
                        'high': float(bar['high'] or bar['close']),
                        'low': float(bar['low'] or bar['close']),
                        'close': float(bar['close']),
                        'volume': int(bar['volume'] or 0)
                    })
            
            return bars

class MarketDataManager:
    """Manages real-time market data ingestion"""
    
    def __init__(self, db_pool):
        self.db_pool = db_pool
        self.client = None
        self.symbols = ['AAPL', 'MSFT', 'GOOGL', 'TSLA', 'SPY', 'QQQ', 'NVDA', 'AMD', 'AMZN', 'META']
        
        # Initialize appropriate client
        if os.getenv('ALPACA_API_KEY'):
            self.client = AlpacaDataClient(
                os.getenv('ALPACA_API_KEY'),
                os.getenv('ALPACA_SECRET_KEY'),
                os.getenv('ALPACA_BASE_URL', 'https://paper-api.alpaca.markets')
            )
        elif os.getenv('IEX_TOKEN'):
            self.client = IEXDataClient(os.getenv('IEX_TOKEN'))
        else:
            raise ValueError("No market data provider configured")
    
    async def initialize(self):
        """Initialize market data client"""
        await self.client.initialize()
        print(f"✅ Market data client initialized: {type(self.client).__name__}")
    
    async def load_historical_data(self):
        """Load historical data for all symbols"""
        print("📊 Loading historical market data...")
        
        for symbol in self.symbols:
            try:
                bars = await self.client.get_historical_bars(symbol, days=30)
                await self._store_bars(bars)
                print(f"✅ Loaded {len(bars)} bars for {symbol}")
                
                # Rate limiting
                await asyncio.sleep(0.1)
                
            except Exception as e:
                print(f"❌ Error loading {symbol}: {e}")
    
    async def start_live_stream(self):
        """Start live market data stream"""
        if hasattr(self.client, 'stream_live_data'):
            print("🔴 Starting live market data stream...")
            await self.client.stream_live_data(self.symbols, self._handle_live_bar)
        else:
            # Fallback: poll for latest data
            await self._poll_latest_data()
    
    async def _handle_live_bar(self, bar: Dict):
        """Handle incoming live bar data"""
        await self._store_bars([bar])
        print(f"📈 {bar['symbol']}: ${bar['close']:.2f} (Vol: {bar['volume']:,})")
    
    async def _poll_latest_data(self):
        """Poll for latest data (fallback for providers without streaming)"""
        print("🔄 Polling for latest market data...")
        
        while True:
            try:
                for symbol in self.symbols:
                    # Get latest bar
                    bars = await self.client.get_historical_bars(symbol, days=1)
                    if bars:
                        latest_bar = bars[-1]
                        await self._store_bars([latest_bar])
                    
                    await asyncio.sleep(1)  # Rate limiting
                
                await asyncio.sleep(60)  # Poll every minute
                
            except Exception as e:
                print(f"❌ Polling error: {e}")
                await asyncio.sleep(30)
    
    async def _store_bars(self, bars: List[Dict]):
        """Store bars in TimescaleDB"""
        if not bars:
            return
        
        async with self.db_pool.acquire() as conn:
            await conn.executemany("""
                INSERT INTO bars (symbol, ts, timeframe, open, high, low, close, volume)
                VALUES ($1, $2, '1m', $3, $4, $5, $6, $7)
                ON CONFLICT (symbol, ts, timeframe) DO UPDATE SET
                    open = EXCLUDED.open,
                    high = EXCLUDED.high,
                    low = EXCLUDED.low,
                    close = EXCLUDED.close,
                    volume = EXCLUDED.volume
            """, [
                (bar['symbol'], bar['ts'], bar['open'], bar['high'], 
                 bar['low'], bar['close'], bar['volume'])
                for bar in bars
            ])

async def main():
    """Test market data client"""
    db_pool = await asyncpg.create_pool(
        "postgresql://trader:trading123@localhost:5432/trading_system"
    )
    
    manager = MarketDataManager(db_pool)
    await manager.initialize()
    
    # Load historical data
    await manager.load_historical_data()
    
    # Start live stream
    await manager.start_live_stream()

if __name__ == "__main__":
    asyncio.run(main())