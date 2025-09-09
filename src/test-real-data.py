#!/usr/bin/env python3
"""Test real market data from Alpaca"""

import asyncio
import sys
import os
sys.path.append('./strategy-engine')

from market_data_client import AlpacaDataClient
import asyncpg

async def test_alpaca_data():
    print("🦙 Testing Alpaca Market Data Connection...")
    
    # Initialize Alpaca client
    client = AlpacaDataClient(
        api_key="PK9DO8U2UB90DPV0PHN4",
        secret_key="PwxrYzRRkPKjuJyxHSrqYfcjitwRPOYOu46p4b9T",
        base_url="https://paper-api.alpaca.markets"
    )
    
    await client.initialize()
    
    # Test getting historical data
    print("📊 Fetching real AAPL data...")
    try:
        bars = await client.get_historical_bars("AAPL", days=1)
        
        if bars:
            latest = bars[-1]
            print(f"✅ Real Market Data Retrieved:")
            print(f"   Symbol: {latest['symbol']}")
            print(f"   Price: ${latest['close']}")
            print(f"   Volume: {latest['volume']:,}")
            print(f"   Time: {latest['ts']}")
            print(f"   Total bars: {len(bars)}")
            
            # Store in database
            db_pool = await asyncpg.create_pool(
                "postgresql://trader:trading123@localhost:5432/trading_system"
            )
            
            async with db_pool.acquire() as conn:
                await conn.executemany("""
                    INSERT INTO bars (symbol, ts, timeframe, open, high, low, close, volume)
                    VALUES ($1, $2, '1m', $3, $4, $5, $6, $7)
                    ON CONFLICT (symbol, ts, timeframe) DO UPDATE SET
                        close = EXCLUDED.close,
                        volume = EXCLUDED.volume
                """, [
                    (bar['symbol'], bar['ts'], bar['open'], bar['high'], 
                     bar['low'], bar['close'], bar['volume'])
                    for bar in bars[-10:]  # Store last 10 bars
                ])
            
            print(f"✅ Stored {min(10, len(bars))} bars in database")
            
            # Now test AI with real data
            from hybrid_bedrock_agent import HybridBedrockTradingAgent, MarketData
            import numpy as np
            
            # Calculate simple indicators from real data
            closes = [bar['close'] for bar in bars[-50:]]  # Last 50 bars
            volumes = [bar['volume'] for bar in bars[-50:]]
            
            if len(closes) >= 20:
                ema_20 = np.mean(closes[-20:])
                ema_50 = np.mean(closes[-50:]) if len(closes) >= 50 else ema_20
                rsi_14 = 50 + (closes[-1] - np.mean(closes[-14:])) * 2  # Simplified RSI
                atr_14 = np.mean([abs(closes[i] - closes[i-1]) for i in range(1, min(15, len(closes)))])
                
                market_data = MarketData(
                    symbol=latest['symbol'],
                    price=latest['close'],
                    volume=latest['volume'],
                    indicators={
                        "ema_20": ema_20,
                        "ema_50": ema_50,
                        "rsi_14": rsi_14,
                        "atr_14": atr_14,
                        "macd": closes[-1] - ema_20,
                        "bb_upper": ema_20 + (atr_14 * 2),
                        "bb_lower": ema_20 - (atr_14 * 2),
                        "volume_sma": np.mean(volumes[-20:])
                    },
                    bars=[
                        {
                            "open": bar['open'],
                            "high": bar['high'], 
                            "low": bar['low'],
                            "close": bar['close'],
                            "volume": bar['volume']
                        } for bar in bars[-5:]
                    ]
                )
                
                print(f"\n🤖 Generating AI signal with REAL market data...")
                
                os.environ['BEDROCK_MODEL_ID'] = 'amazon.nova-pro-v1:0'
                agent = HybridBedrockTradingAgent()
                
                signal = await agent.analyze_market_data(market_data)
                
                if signal:
                    print(f"✅ AI Signal from REAL data:")
                    print(f"   Symbol: {signal.symbol}")
                    print(f"   Side: {signal.side.upper()}")
                    print(f"   Entry: ${signal.entry}")
                    print(f"   Stop: ${signal.stop_loss}")
                    print(f"   Targets: {signal.take_profits}")
                    print(f"   Confidence: {signal.confidence:.1%}")
                    print(f"   Real Price: ${latest['close']}")
                    print(f"   Real Volume: {latest['volume']:,}")
                else:
                    print("❌ No signal generated")
            
            await db_pool.close()
            
        else:
            print("❌ No data received")
            
    except Exception as e:
        print(f"❌ Error: {e}")
    
    await client.session.close()

if __name__ == "__main__":
    asyncio.run(test_alpaca_data())