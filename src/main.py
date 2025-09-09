"""
TradingAI Market Data Service
Real-time market data ingestion
"""

import asyncio

class MarketDataService:
    async def start(self):
        print("🔴 Market data service started")
        while True:
            await asyncio.sleep(1)

if __name__ == "__main__":
    service = MarketDataService()
    asyncio.run(service.start())
