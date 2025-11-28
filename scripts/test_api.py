"""
Script de test pour l'API CoinGecko
===================================
Utilisé pour vérifier que l'API fonctionne avant de lancer le pipeline
"""

import requests
import json
from datetime import datetime

COINGECKO_API_URL = "https://api.coingecko.com/api/v3/coins/markets"

def test_api():
    """Test l'API CoinGecko"""
    print("=" * 60)
    print("🧪 TEST DE L'API COINGECKO")
    print("=" * 60)
    
    params = {
        'vs_currency': 'usd',
        'ids': 'bitcoin,ethereum,cardano',
        'order': 'market_cap_desc',
        'per_page': 10,
        'page': 1,
        'sparkline': 'false'
    }
    
    try:
        print("\n📡 Appel de l'API...")
        response = requests.get(COINGECKO_API_URL, params=params, timeout=30)
        response.raise_for_status()
        
        data = response.json()
        
        print(f"\n✅ Succès! {len(data)} cryptos récupérées:\n")
        
        for coin in data:
            print(f"""
╔══════════════════════════════════════════════════
║ 🪙  {coin['name']} ({coin['symbol'].upper()})
╠══════════════════════════════════════════════════
║ 💰 Prix:          ${coin['current_price']:,.2f}
║ 📊 Market Cap:    ${coin['market_cap']:,}
║ 📈 Rang:          #{coin['market_cap_rank']}
║ 📉 Change 24h:    {coin['price_change_percentage_24h']:.2f}%
║ 🔝 High 24h:      ${coin['high_24h']:,.2f}
║ 🔻 Low 24h:       ${coin['low_24h']:,.2f}
╚══════════════════════════════════════════════════
""")
        
        print("\n📋 Exemple de données JSON brutes:")
        print(json.dumps(data[0], indent=2))
        
        return True
        
    except requests.exceptions.RequestException as e:
        print(f"\n❌ Erreur: {e}")
        return False

if __name__ == "__main__":
    test_api()