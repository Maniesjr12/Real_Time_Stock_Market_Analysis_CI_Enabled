

import requests

url = "https://alpha-vantage.p.rapidapi.com/query"

querystring = {"datatype":"json","output_size":"compact","interval":"5min","function":"TIME_SERIES_INTRADAY","symbol":"MSFT"}

headers = {
	"x-rapidapi-key": "c4a62b4233msh1029e035b3cbe8bp1cfbfbjsnc425475cd4c9",
	"x-rapidapi-host": "alpha-vantage.p.rapidapi.com"
}




def get_stocks(symbols =["DIS","NVDA", "KO", "AAPL", "AAT", "JPM"]):

    results = []

    for symbol in range( len(symbols)):
        querystring = {"datatype":"json","output_size":"compact","interval":"5min","function":"TIME_SERIES_INTRADAY","symbol":symbols[symbol]}

        try:
            response = requests.get(url, headers=headers, params=querystring)

            data = response.json()

            results.append(data)

        except requests.exceptions.RequestException as e:
            print(f"Error on stock: {e}")
            break

    return results

def extract_results(results):
    records = []
    for result in results:

        symbol = result['Meta Data']['2. Symbol']

        for timestamp, data in result['Time Series (5min)'].items():
            
            record = {
                "symbol": symbol,
                "date": timestamp,
                "open": data["1. open"],
                "close": data["4. close"],
                "high": data["2. high"],
                "low": data["3. low"]
            }

            records.append(record)
    return records
    
